//! Colours, fonts and the few controls the whole app is built from. Matches the web app:
//! ink and red come from the logo, and the colour of a room comes from the song that's playing.

use egui::{
    self, epaint::PathShape, pos2, vec2, Align2, Color32, CursorIcon, FontFamily, FontId, Painter, Pos2, Rect, Response, RichText,
    Rounding, Sense, Shape, Stroke, Ui, Vec2, WidgetInfo, WidgetType,
};

pub const INK: Color32 = Color32::from_rgb(0x10, 0x10, 0x14);
pub const PANEL: Color32 = Color32::from_rgb(0x18, 0x18, 0x1e);
pub const RAISED: Color32 = Color32::from_rgb(0x23, 0x23, 0x2b);
pub const LINE: Color32 = Color32::from_rgb(0x2f, 0x2f, 0x39);
pub const TEXT: Color32 = Color32::from_rgb(0xf5, 0xf5, 0xf7);
pub const SOFT: Color32 = Color32::from_rgb(0xa6, 0xa6, 0xb3);
pub const RED: Color32 = Color32::from_rgb(0xf0, 0x42, 0x42);
pub const RED_DEEP: Color32 = Color32::from_rgb(0xd4, 0x2f, 0x2f);
pub const GREEN: Color32 = Color32::from_rgb(0x4f, 0xd1, 0x8b);
pub const AMBER: Color32 = Color32::from_rgb(0xf2, 0xb8, 0x4b);

const CONTROL: f32 = 8.0;

pub fn semibold(size: f32) -> FontId {
    FontId::new(size, FontFamily::Name("semibold".into()))
}

pub fn regular(size: f32) -> FontId {
    FontId::proportional(size)
}

pub fn title(text: impl Into<String>, size: f32) -> RichText {
    RichText::new(text).font(semibold(size)).color(TEXT)
}

pub fn soft(text: impl Into<String>) -> RichText {
    RichText::new(text).color(SOFT)
}

pub fn setup(ctx: &egui::Context) {
    ctx.set_theme(egui::Theme::Dark);
    ctx.set_fonts(fonts());

    let mut style = (*ctx.style()).clone();
    use egui::TextStyle::{Body, Button, Heading, Small};
    style.text_styles.insert(Body, regular(14.5));
    style.text_styles.insert(Button, semibold(14.0));
    style.text_styles.insert(Small, regular(12.5));
    style.text_styles.insert(Heading, semibold(20.0));
    style.spacing.item_spacing = vec2(8.0, 6.0);
    style.spacing.button_padding = vec2(14.0, 7.0);
    style.spacing.interact_size.y = 32.0;
    style.spacing.scroll.floating = true;
    style.spacing.scroll.bar_width = 8.0;
    style.interaction.selectable_labels = false;
    style.interaction.tooltip_delay = 0.35;

    let v = &mut style.visuals;
    *v = egui::Visuals::dark();
    v.panel_fill = INK;
    v.window_fill = PANEL;
    v.window_stroke = Stroke::new(1.0_f32, LINE);
    v.window_rounding = Rounding::same(16.0);
    v.window_shadow = egui::epaint::Shadow { offset: vec2(0.0, 12.0), blur: 40.0, spread: 0.0, color: Color32::from_black_alpha(140) };
    v.menu_rounding = Rounding::same(CONTROL);
    v.extreme_bg_color = INK;
    v.hyperlink_color = RED;
    v.selection.bg_fill = Color32::from_rgb(0x6a, 0x26, 0x28);
    v.selection.stroke = Stroke::new(1.0_f32, TEXT);
    v.override_text_color = Some(TEXT);
    let w = &mut v.widgets;
    for state in [&mut w.noninteractive, &mut w.inactive, &mut w.hovered, &mut w.active, &mut w.open] {
        state.rounding = Rounding::same(CONTROL);
        state.bg_fill = RAISED;
        state.weak_bg_fill = RAISED;
        state.bg_stroke = Stroke::new(1.0_f32, LINE);
        state.fg_stroke = Stroke::new(1.0_f32, TEXT);
        state.expansion = 0.0;
    }
    w.hovered.bg_fill = LINE;
    w.hovered.weak_bg_fill = LINE;
    w.hovered.bg_stroke = Stroke::new(1.0_f32, SOFT);
    w.active.weak_bg_fill = PANEL;
    ctx.set_style(style);
}

/// Segoe UI from Windows, with the built-in fonts for symbols and one Asian font behind it.
fn fonts() -> egui::FontDefinitions {
    let mut fonts = egui::FontDefinitions::default();
    let mut load = |name: &str, files: &[&str]| -> bool {
        let data = files.iter().find_map(|f| crate::util::map_file(&std::path::Path::new(r"C:\Windows\Fonts").join(f)));
        let found = data.is_some();
        if let Some(data) = data {
            fonts.font_data.insert(name.into(), egui::FontData::from_static(data));
        }
        found
    };
    let has_regular = load("ui", &["segoeui.ttf"]);
    let has_semibold = load("ui-semibold", &["seguisb.ttf", "segoeuib.ttf"]);
    let has_asian = load("asian", &["YuGothM.ttc", "YuGothR.ttc", "msgothic.ttc", "meiryo.ttc", "msyh.ttc"]);
    let has_korean = load("korean", &["malgun.ttf"]);
    let has_indic = load("indic", &["Nirmala.ttc", "Nirmala.ttf"]);

    let builtin = fonts.families.get(&FontFamily::Proportional).cloned().unwrap_or_default();
    let mut family = |family: FontFamily, first: Option<&str>| {
        let mut list: Vec<String> = first.iter().map(|s| s.to_string()).collect();
        if has_regular && first != Some("ui") {
            list.push("ui".into());
        }
        list.extend(builtin.iter().cloned());
        for (available, name) in [(has_asian, "asian"), (has_korean, "korean"), (has_indic, "indic")] {
            if available {
                list.push(name.into());
            }
        }
        fonts.families.insert(family, list);
    };
    family(FontFamily::Proportional, has_regular.then_some("ui"));
    family(FontFamily::Name("semibold".into()), has_semibold.then_some("ui-semibold"));
    fonts
}

pub fn mix(a: Color32, b: Color32, t: f32) -> Color32 {
    let m = |x: u8, y: u8| (f32::from(x) + (f32::from(y) - f32::from(x)) * t) as u8;
    Color32::from_rgb(m(a.r(), b.r()), m(a.g(), b.g()), m(a.b(), b.b()))
}

// ---- Buttons ----

pub fn primary(ui: &mut Ui, text: &str, enabled: bool) -> Response {
    let button = egui::Button::new(RichText::new(text).font(semibold(14.0)).color(Color32::WHITE)).fill(RED_DEEP).stroke(Stroke::NONE);
    ui.add_enabled(enabled, button)
}

pub fn quiet(ui: &mut Ui, text: &str) -> Response {
    ui.add(egui::Button::new(RichText::new(text).font(semibold(14.0))).fill(Color32::TRANSPARENT).stroke(Stroke::NONE))
}

pub fn danger(ui: &mut Ui, text: &str, enabled: bool) -> Response {
    let button = egui::Button::new(RichText::new(text).font(semibold(14.0)).color(RED)).fill(Color32::from_rgb(0x36, 0x1c, 0x20)).stroke(Stroke::NONE);
    ui.add_enabled(enabled, button)
}

pub fn field(ui: &mut Ui, text: &mut String, hint: &str, width: f32) -> Response {
    ui.add(egui::TextEdit::singleline(text).hint_text(soft(hint)).desired_width(width - 20.0).margin(vec2(10.0, 8.0)))
}

pub fn password(ui: &mut Ui, text: &mut String, hint: &str, width: f32) -> Response {
    ui.add(egui::TextEdit::singleline(text).password(true).hint_text(soft(hint)).desired_width(width - 20.0).margin(vec2(10.0, 8.0)))
}

/// True if Enter was pressed in this field.
pub fn submitted(ui: &Ui, field: &Response) -> bool {
    field.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter))
}

// ---- Icons ----

#[derive(Clone, Copy, PartialEq)]
pub enum Icon {
    Play,
    Pause,
    Next,
    Previous,
    Volume,
    Muted,
    Trash,
    Plus,
    Close,
    Back,
    Settings,
    Select,
    Lock,
    Endless,
}

pub fn icon_button(ui: &mut Ui, icon: Icon, size: f32, tip: &str, enabled: bool) -> Response {
    let (rect, response) = ui.allocate_exact_size(Vec2::splat(size), if enabled { Sense::click() } else { Sense::hover() });
    response.widget_info(|| WidgetInfo::labeled(WidgetType::Button, enabled, tip));
    let highlighted = enabled && (response.hovered() || response.has_focus());
    if highlighted {
        ui.painter().rect_filled(rect, CONTROL, RAISED);
    }
    let color = if !enabled { mix(INK, SOFT, 0.45) } else if highlighted { TEXT } else { SOFT };
    draw_icon(ui.painter(), icon, Rect::from_center_size(rect.center(), Vec2::splat(size * 0.5)), color);
    let response = if enabled { response.on_hover_cursor(CursorIcon::PointingHand) } else { response };
    response.on_hover_text(tip)
}

/// The one big button: a red disc.
pub fn play_button(ui: &mut Ui, playing: bool, tip: &str, enabled: bool) -> Response {
    let (rect, response) = ui.allocate_exact_size(Vec2::splat(52.0), if enabled { Sense::click() } else { Sense::hover() });
    response.widget_info(|| WidgetInfo::labeled(WidgetType::Button, enabled, tip));
    let fill = if !enabled { RAISED } else if response.hovered() || response.has_focus() { RED } else { RED_DEEP };
    ui.painter().circle_filled(rect.center(), 26.0, fill);
    if response.has_focus() {
        ui.painter().circle_stroke(rect.center(), 25.0, Stroke::new(2.0_f32, TEXT));
    }
    let shift = if playing { 0.0 } else { 2.0 };
    let area = Rect::from_center_size(rect.center() + vec2(shift, 0.0), Vec2::splat(22.0));
    draw_icon(ui.painter(), if playing { Icon::Pause } else { Icon::Play }, area, if enabled { Color32::WHITE } else { SOFT });
    let response = if enabled { response.on_hover_cursor(CursorIcon::PointingHand) } else { response };
    response.on_hover_text(tip)
}

pub fn draw_icon(painter: &Painter, icon: Icon, rect: Rect, color: Color32) {
    let at = |x: f32, y: f32| rect.lerp_inside(vec2(x, y));
    let line = Stroke::new((rect.width() * 0.1).max(1.4), color);
    let fill = |points: Vec<Pos2>| painter.add(Shape::convex_polygon(points, color, Stroke::NONE));
    let path = |points: Vec<Pos2>| painter.add(Shape::line(points, line));
    let bar = |x0: f32, x1: f32| painter.rect_filled(Rect::from_min_max(at(x0, 0.05), at(x1, 0.95)), 1.5, color);
    let arc = |center: Pos2, radius: f32, from: f32, to: f32| {
        let points = (0..=16).map(|i| {
            let a = egui::lerp(from..=to, i as f32 / 16.0).to_radians();
            center + radius * rect.width() * vec2(a.cos(), a.sin())
        });
        painter.add(PathShape::line(points.collect(), line));
    };
    match icon {
        Icon::Play => {
            fill(vec![at(0.12, 0.02), at(0.95, 0.5), at(0.12, 0.98)]);
        }
        Icon::Pause => {
            bar(0.12, 0.4);
            bar(0.6, 0.88);
        }
        Icon::Next => {
            fill(vec![at(0.05, 0.05), at(0.75, 0.5), at(0.05, 0.95)]);
            bar(0.8, 0.96);
        }
        Icon::Previous => {
            fill(vec![at(0.95, 0.05), at(0.95, 0.95), at(0.25, 0.5)]);
            bar(0.04, 0.2);
        }
        Icon::Volume | Icon::Muted => {
            painter.rect_filled(Rect::from_min_max(at(0.0, 0.33), at(0.2, 0.67)), 0.0, color);
            fill(vec![at(0.18, 0.33), at(0.48, 0.08), at(0.48, 0.92), at(0.18, 0.67)]);
            if icon == Icon::Volume {
                arc(at(0.48, 0.5), 0.2, -50.0, 50.0);
                arc(at(0.48, 0.5), 0.42, -50.0, 50.0);
            } else {
                path(vec![at(0.65, 0.33), at(0.98, 0.67)]);
                path(vec![at(0.98, 0.33), at(0.65, 0.67)]);
            }
        }
        Icon::Trash => {
            path(vec![at(0.05, 0.22), at(0.95, 0.22)]);
            path(vec![at(0.35, 0.22), at(0.38, 0.05), at(0.62, 0.05), at(0.65, 0.22)]);
            path(vec![at(0.17, 0.22), at(0.24, 0.97), at(0.76, 0.97), at(0.83, 0.22)]);
        }
        Icon::Plus => {
            path(vec![at(0.5, 0.08), at(0.5, 0.92)]);
            path(vec![at(0.08, 0.5), at(0.92, 0.5)]);
        }
        Icon::Close => {
            path(vec![at(0.15, 0.15), at(0.85, 0.85)]);
            path(vec![at(0.85, 0.15), at(0.15, 0.85)]);
        }
        Icon::Back => {
            path(vec![at(0.62, 0.08), at(0.2, 0.5), at(0.62, 0.92)]);
        }
        Icon::Settings => {
            for (y, x) in [(0.2, 0.7), (0.5, 0.3), (0.8, 0.6)] {
                path(vec![at(0.0, y), at(1.0, y)]);
                painter.circle_filled(at(x, y), rect.width() * 0.13, color);
            }
        }
        Icon::Select => {
            painter.rect_stroke(rect.shrink(rect.width() * 0.05), 3.0, line);
            path(vec![at(0.27, 0.52), at(0.44, 0.7), at(0.75, 0.32)]);
        }
        Icon::Lock => {
            painter.rect_filled(Rect::from_min_max(at(0.12, 0.45), at(0.88, 1.0)), 2.0, color);
            arc(at(0.5, 0.42), 0.24, 180.0, 360.0);
        }
        Icon::Endless => {
            let points = (0..=40).map(|i| {
                let t = i as f32 / 40.0 * std::f32::consts::TAU;
                let d = 1.0 + t.sin().powi(2);
                at(0.5 + 0.55 * t.cos() / d, 0.5 + 0.75 * t.sin() * t.cos() / d)
            });
            painter.add(PathShape::closed_line(points.collect(), line));
        }
    }
}

// ---- Sliders ----

/// Returns the new value (0 to 1) while it is being dragged, and whether it was let go.
pub fn slider(ui: &mut Ui, value: f32, width: f32, enabled: bool, label: &str) -> (Option<f32>, bool) {
    let (rect, response) = ui.allocate_exact_size(vec2(width, 20.0), if enabled { Sense::click_and_drag() } else { Sense::hover() });
    response.widget_info(|| WidgetInfo::slider(enabled, f64::from(value), label));
    let area = rect.shrink2(vec2(7.0, 0.0));
    let new = response
        .interact_pointer_pos()
        .filter(|_| enabled)
        .map(|p| ((p.x - area.left()) / area.width().max(1.0)).clamp(0.0, 1.0));
    let step = |ui: &Ui| ui.input(|i| f32::from(i8::from(i.key_pressed(egui::Key::ArrowRight)) - i8::from(i.key_pressed(egui::Key::ArrowLeft))));
    let nudged = if response.has_focus() && enabled { step(ui) } else { 0.0 };
    if response.has_focus() {
        // Otherwise the arrow keys would move on to the next control.
        ui.memory_mut(|m| m.set_focus_lock_filter(response.id, egui::EventFilter { horizontal_arrows: true, ..Default::default() }));
    }
    let new = new.or((nudged != 0.0).then(|| (value + nudged * 0.02).clamp(0.0, 1.0)));
    let shown = new.unwrap_or(value).clamp(0.0, 1.0);
    let y = area.center().y;
    let x = egui::lerp(area.x_range(), shown);
    let active = enabled && (response.hovered() || response.dragged() || response.has_focus());
    let painter = ui.painter();
    painter.rect_filled(Rect::from_min_max(pos2(area.left(), y - 2.0), pos2(area.right(), y + 2.0)), 2.0, LINE);
    painter.rect_filled(Rect::from_min_max(pos2(area.left(), y - 2.0), pos2(x, y + 2.0)), 2.0, if active { RED } else { TEXT });
    if active {
        painter.circle_filled(pos2(x, y), 6.5, TEXT);
    }
    (new, response.drag_stopped() || response.clicked() || nudged != 0.0)
}

// ---- Text and pictures ----

/// One line of text, cut with an ellipsis if it doesn't fit.
pub fn line(painter: &Painter, at: Pos2, width: f32, text: &str, font: FontId, color: Color32) -> Rect {
    let mut job = egui::text::LayoutJob::simple_singleline(text.replace('\n', " "), font, color);
    job.wrap = egui::text::TextWrapping::truncate_at_width(width.max(0.0));
    let galley = painter.layout_job(job);
    let rect = Rect::from_min_size(at, galley.size());
    painter.galley(at, galley, color);
    rect
}

pub fn centered(painter: &Painter, rect: Rect, text: &str, font: FontId, color: Color32) {
    painter.text(rect.center(), Align2::CENTER_CENTER, text, font, color);
}

/// Fill `rect` with a picture, cropping what doesn't fit.
pub fn picture(painter: &Painter, rect: Rect, texture: Option<&egui::TextureHandle>, rounding: f32) {
    let Some(texture) = texture else {
        painter.rect_filled(rect, rounding, RAISED);
        let size = rect.height() * 0.32;
        draw_icon(painter, Icon::Play, Rect::from_center_size(rect.center(), Vec2::splat(size)), LINE);
        return;
    };
    let size = texture.size_vec2();
    let scale = (rect.width() / size.x).max(rect.height() / size.y);
    let used = rect.size() / (size * scale);
    let uv = Rect::from_center_size(pos2(0.5, 0.5), used);
    painter.add(egui::epaint::RectShape {
        rect,
        rounding: Rounding::same(rounding),
        fill: Color32::WHITE,
        stroke: Stroke::NONE,
        blur_width: 0.0,
        fill_texture_id: texture.id(),
        uv,
    });
}

/// A light from above in the colour of the song.
pub fn glow(painter: &Painter, rect: Rect, color: Color32) {
    let mut mesh = egui::Mesh::default();
    let top = mix(INK, color, 0.42);
    mesh.colored_vertex(rect.left_top(), top);
    mesh.colored_vertex(rect.right_top(), top);
    mesh.colored_vertex(rect.right_bottom(), INK);
    mesh.colored_vertex(rect.left_bottom(), INK);
    mesh.add_triangle(0, 1, 2);
    mesh.add_triangle(0, 2, 3);
    painter.add(Shape::mesh(mesh));
}
