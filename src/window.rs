//! Runs the window. Like eframe, but drawing with [`Renderer`] instead of a graphics driver.
//! The app keeps being updated while its window is hidden or minimised, only less often.

use crate::render::Renderer;
use egui::{ViewportBuilder, ViewportCommand, ViewportEvent, ViewportId, ViewportInfo};
use winit::application::ApplicationHandler;
use winit::error::EventLoopError;
use winit::event::WindowEvent;
use winit::event_loop::{ActiveEventLoop, ControlFlow, EventLoop};
use winit::window::{Theme, Window, WindowId};
use std::num::NonZeroU32;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// Nothing is drawn more often than this.
const FRAME: Duration = Duration::from_millis(15);
const FRAME_UNSEEN: Duration = Duration::from_millis(200);
/// Large enough for the biggest picture. Letters are kept in a texture this wide.
const MAX_TEXTURE: usize = 1024;

pub trait App {
    fn update(&mut self, ctx: &egui::Context);
    fn on_exit(&mut self);
}

type Surface = softbuffer::Surface<Rc<Window>, Rc<Window>>;

struct Open<A> {
    window: Rc<Window>,
    input: egui_winit::State,
    info: ViewportInfo,
    app: A,
    /// Only while the window can be seen.
    surface: Option<Surface>,
}

struct Runner<A, F> {
    ctx: egui::Context,
    builder: ViewportBuilder,
    create: Option<F>,
    open: Option<Open<A>>,
    renderer: Renderer,
    /// When the next frame is wanted.
    next: Option<Instant>,
    last: Option<Instant>,
}

/// Open the window and return once it was closed.
pub fn run<A: App>(builder: ViewportBuilder, create: impl FnOnce(&egui::Context) -> A) -> Result<(), EventLoopError> {
    let events = EventLoop::<Instant>::with_user_event().build()?;
    let ctx = egui::Context::default();
    let proxy = events.create_proxy();
    ctx.set_request_repaint_callback(move |request| {
        if let Some(when) = Instant::now().checked_add(request.delay) {
            let _ = proxy.send_event(when);
        }
    });
    let mut runner = Runner { ctx, builder, create: Some(create), open: None, renderer: Renderer::default(), next: None, last: None };
    events.run_app(&mut runner)
}

impl<A: App, F: FnOnce(&egui::Context) -> A> Runner<A, F> {
    fn want_frame(&mut self, when: Instant) {
        self.next = Some(self.next.map_or(when, |next| next.min(when)));
    }

    fn unseen(&self) -> bool {
        self.open.as_ref().is_none_or(|o| o.window.is_visible() == Some(false) || o.window.is_minimized() == Some(true))
    }

    /// Update the app and show what changed, or everything if `whole`.
    fn frame(&mut self, events: &ActiveEventLoop, whole: bool) {
        let unseen = self.unseen();
        let Some(open) = &mut self.open else { return };
        self.next = None;
        let first = self.last.replace(Instant::now()).is_none();

        egui_winit::update_viewport_info(&mut open.info, &self.ctx, &open.window, false);
        let closing = open.info.close_requested();
        open.input.egui_input_mut().viewports.insert(ViewportId::ROOT, open.info.clone());
        open.info.events.clear();
        let input = open.input.take_egui_input(&open.window);
        let mut output = self.ctx.run(input, |ctx| open.app.update(ctx));
        open.input.handle_platform_output(&open.window, output.platform_output);

        self.renderer.set_textures(&output.textures_delta);
        let size = open.window.inner_size();
        match (NonZeroU32::new(size.width), NonZeroU32::new(size.height)) {
            (Some(width), Some(height)) if !unseen || first => {
                let shapes = self.ctx.tessellate(output.shapes, output.pixels_per_point);
                if let Err(error) = show(open, &mut self.renderer, (width, height), output.pixels_per_point, shapes, whole) {
                    log_debug!("[Window] Could not draw: {error}");
                    open.surface = None;
                    self.renderer.forget();
                }
            }
            _ => {
                open.surface = None;
                self.renderer.forget();
            }
        }
        self.renderer.free_textures(&output.textures_delta);

        let commands = output.viewport_output.remove(&ViewportId::ROOT).map(|v| v.commands).unwrap_or_default();
        if closing && !commands.contains(&ViewportCommand::CancelClose) {
            events.exit();
            return;
        }
        egui_winit::process_viewport_commands(&self.ctx, &mut open.info, commands, &open.window, &mut Default::default());
        if !open.info.events.is_empty() {
            self.want_frame(Instant::now());
        }
    }
}

fn show<A>(
    open: &mut Open<A>,
    renderer: &mut Renderer,
    (width, height): (NonZeroU32, NonZeroU32),
    scale: f32,
    shapes: Vec<egui::ClippedPrimitive>,
    whole: bool,
) -> Result<(), softbuffer::SoftBufferError> {
    let surface = match &mut open.surface {
        Some(surface) => surface,
        none => {
            renderer.forget();
            let context = softbuffer::Context::new(open.window.clone())?;
            none.insert(softbuffer::Surface::new(&context, open.window.clone())?)
        }
    };
    surface.resize(width, height)?;
    let mut buffer = surface.buffer_mut()?;
    let areas = renderer.paint(&mut buffer, (width.get(), height.get()), scale, crate::theme::INK, shapes);
    if whole {
        return buffer.present();
    }
    let damage: Vec<softbuffer::Rect> = areas
        .iter()
        .filter_map(|a| {
            Some(softbuffer::Rect {
                x: u32::try_from(a.left).ok()?,
                y: u32::try_from(a.top).ok()?,
                width: NonZeroU32::new(u32::try_from(a.right - a.left).ok()?)?,
                height: NonZeroU32::new(u32::try_from(a.bottom - a.top).ok()?)?,
            })
        })
        .collect();
    if damage.is_empty() {
        return Ok(());
    }
    buffer.present_with_damage(&damage)
}

impl<A: App, F: FnOnce(&egui::Context) -> A> ApplicationHandler<Instant> for Runner<A, F> {
    fn resumed(&mut self, events: &ActiveEventLoop) {
        let Some(create) = self.create.take() else { return };
        // Shown once there is something in it.
        let builder = self.builder.clone().with_visible(false);
        let window = match egui_winit::create_window(&self.ctx, events, &builder) {
            Ok(window) => Rc::new(window),
            Err(error) => {
                log_debug!("[Window] Could not open: {error}");
                events.exit();
                return;
            }
        };
        window.set_theme(Some(Theme::Dark));
        let scale = window.scale_factor() as f32;
        let input = egui_winit::State::new(self.ctx.clone(), ViewportId::ROOT, events, Some(scale), None, Some(MAX_TEXTURE));
        let mut info = ViewportInfo::default();
        egui_winit::update_viewport_info(&mut info, &self.ctx, &window, true);
        let app = create(&self.ctx);
        self.open = Some(Open { window: window.clone(), input, info, app, surface: None });
        self.frame(events, true);
        window.set_visible(true);
        self.want_frame(Instant::now());
    }

    fn window_event(&mut self, events: &ActiveEventLoop, _: WindowId, event: WindowEvent) {
        let Some(open) = &mut self.open else { return };
        match event {
            WindowEvent::RedrawRequested => return self.frame(events, true),
            WindowEvent::CloseRequested => open.info.events.push(ViewportEvent::Close),
            // Draw at the new size right away instead of showing a stretched or empty window.
            WindowEvent::Resized(_) => open.window.request_redraw(),
            _ => {}
        }
        let wanted = open.input.on_window_event(&open.window, &event).repaint;
        if wanted || matches!(event, WindowEvent::CloseRequested | WindowEvent::Focused(_) | WindowEvent::Occluded(_)) {
            self.want_frame(Instant::now());
        }
    }

    fn user_event(&mut self, _: &ActiveEventLoop, when: Instant) {
        self.want_frame(when);
    }

    fn about_to_wait(&mut self, events: &ActiveEventLoop) {
        let pause = if self.unseen() { FRAME_UNSEEN } else { FRAME };
        let earliest = |next: Instant, last: Option<Instant>| last.map_or(next, |last| next.max(last + pause));
        if self.next.is_some_and(|next| earliest(next, self.last) <= Instant::now()) {
            self.frame(events, false);
        }
        events.set_control_flow(match self.next {
            Some(next) => ControlFlow::WaitUntil(earliest(next, self.last)),
            None => ControlFlow::Wait,
        });
    }

    fn exiting(&mut self, _: &ActiveEventLoop) {
        if let Some(mut open) = self.open.take() {
            open.window.set_visible(false);
            open.app.on_exit();
        }
    }
}
