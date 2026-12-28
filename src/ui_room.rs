//! The room: what's playing, and the queue, chat and people beside it.

use crate::app::SyncYtmApp;
use crate::engine::{Health, Tone};
use crate::models::VideoItem;
use crate::session::RoomSession;
use crate::sync::queue::row_id;
use crate::theme::{self, soft, title, Icon};
use crate::util::format_duration;
use crate::youtube::parse_link;
use egui::{self, pos2, vec2, Align, Color32, CursorIcon, Layout, Margin, Rect, RichText, Sense, Stroke, Ui, Vec2};
use std::collections::HashSet;
use std::time::Duration;

const ROW: f32 = 60.0;
const SITE: &str = "https://syncytm.netlify.app/room/";

#[derive(Default, Clone, Copy, PartialEq)]
pub enum Tab {
    #[default]
    Queue,
    Add,
    Chat,
    People,
}

/// What this window shows of a room. Starts afresh for every room.
#[derive(Default)]
pub struct RoomView {
    tab: Tab,
    query: String,
    pub search: u64,
    pub searching: bool,
    pub results: Option<Vec<VideoItem>>,
    chat: String,
    seeking: Option<f32>,
    muted_volume: Option<f32>,
    shown_row: Option<usize>,
    selecting: bool,
    selected: HashSet<String>,
    confirm_clear: Option<f64>,
    glow: Option<Color32>,
}

/// What a click on a row asks for. Applied once drawing is done.
enum Act {
    Play(VideoItem),
    Remove(Vec<String>),
    Add(Vec<VideoItem>),
    Ask(VideoItem),
}

impl SyncYtmApp {
    /// Returns true to leave the room.
    pub fn ui_room(&mut self, ctx: &egui::Context, s: &mut RoomSession) -> bool {
        if s.engine.playing {
            ctx.request_repaint_after(Duration::from_millis(100));
        }
        self.room_keys(ctx, s);
        let screen = ctx.screen_rect();
        self.paint_glow(ctx, s, screen);
        let leave = self.room_header(ctx, s);

        let width = (screen.width() * 0.36).clamp(300.0, 420.0);
        // An inner margin, because egui forgets to subtract the outer one from the width.
        let frame = egui::Frame::none().inner_margin(Margin { left: 0.0, right: 16.0, top: 4.0, bottom: 16.0 });
        egui::SidePanel::right("sidebar").exact_width(width).resizable(false).show_separator_line(false).frame(frame).show(ctx, |ui| {
            ui.painter().rect_filled(ui.max_rect(), 16.0, theme::PANEL);
            self.sidebar(ui, s);
        });
        let frame = egui::Frame::none().inner_margin(Margin { left: 24.0, right: 24.0, top: 4.0, bottom: 20.0 });
        egui::CentralPanel::default().frame(frame).show(ctx, |ui| self.now_playing(ui, s));
        leave
    }

    fn room_keys(&mut self, ctx: &egui::Context, s: &mut RoomSession) {
        // Not while typing, and not when Space is about to press the focused button.
        if ctx.memory(|m| m.focused().is_none()) && ctx.input(|i| i.key_pressed(egui::Key::Space)) {
            s.engine.toggle_play();
        }
    }

    fn paint_glow(&mut self, ctx: &egui::Context, s: &RoomSession, screen: Rect) {
        let picture = s.engine.current.as_ref().and_then(|v| self.thumbnails.small(ctx, &v.id));
        let goal = picture.map_or(theme::INK, |p| p.color);
        let color = self.view.glow.map_or(goal, |c| if c == goal { c } else { theme::mix(c, goal, 0.2) });
        // Integer colours stop moving just short of the goal.
        let close = [color.r().abs_diff(goal.r()), color.g().abs_diff(goal.g()), color.b().abs_diff(goal.b())].iter().all(|d| *d < 6);
        self.view.glow = Some(if close { goal } else { color });
        if !close {
            ctx.request_repaint();
        }
        let painter = ctx.layer_painter(egui::LayerId::background());
        painter.rect_filled(screen, 0.0, theme::INK);
        theme::glow(&painter, Rect::from_min_size(screen.min, vec2(screen.width(), screen.height() * 0.75)), color);
    }

    fn room_header(&mut self, ctx: &egui::Context, s: &mut RoomSession) -> bool {
        let mut leave = false;
        let frame = egui::Frame::none().inner_margin(Margin::symmetric(16.0, 10.0));
        egui::TopBottomPanel::top("room-header").frame(frame).show_separator_line(false).show(ctx, |ui| {
            ui.horizontal(|ui| {
                leave = theme::icon_button(ui, Icon::Back, 34.0, "Leave room", true).clicked();
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if theme::icon_button(ui, Icon::Settings, 34.0, "Settings", true).clicked() {
                        self.open_settings(ctx);
                    }
                    if ui.button("Copy invite").clicked() {
                        ctx.copy_text(format!("{SITE}{}", s.room_id));
                        self.toast(Tone::Good, if s.is_private { "Link copied. They’ll also need the password." } else { "Invite link copied" });
                    }
                    sync_badge(ui, s);
                    ui.with_layout(Layout::left_to_right(Align::Center), |ui| {
                        ui.add(egui::Label::new(title(&s.name, 17.0)).truncate()).on_hover_text(&s.name);
                    });
                });
            });
        });
        leave
    }

    // ---- What's playing ----

    fn now_playing(&mut self, ui: &mut Ui, s: &mut RoomSession) {
        let area = ui.available_rect_before_wrap();
        let controls = 176.0;
        let space = vec2(area.width(), (area.height() - controls).max(80.0));
        let width = space.x.min(space.y * 16.0 / 9.0).min(960.0);
        let art = Rect::from_center_size(pos2(area.center().x, area.top() + space.y / 2.0), vec2(width, width * 9.0 / 16.0));
        let picture = s.engine.current.as_ref().and_then(|v| self.thumbnails.large(ui.ctx(), &v.id));
        theme::picture(ui.painter(), art, picture.as_ref().map(|p| &p.texture), 14.0);
        if s.engine.health == Health::Loading && s.engine.is_loading() {
            let badge = Rect::from_center_size(art.center(), Vec2::splat(56.0));
            ui.painter().rect_filled(badge, 28.0, Color32::from_black_alpha(150));
            ui.put(badge.shrink(14.0), egui::Spinner::new().color(theme::TEXT));
        }

        let below = Rect::from_min_max(pos2(area.left(), area.bottom() - controls + 14.0), area.max);
        ui.allocate_new_ui(egui::UiBuilder::new().max_rect(below), |ui| self.controls(ui, s));
    }

    fn controls(&mut self, ui: &mut Ui, s: &mut RoomSession) {
        let e = &mut s.engine;
        let control = e.can_control();
        let (name, artist) = match &e.current {
            Some(v) => (v.title.clone(), v.channel.clone()),
            None => (
                "Nothing playing yet".into(),
                match (control, e.queue.is_empty()) {
                    (false, _) => "Request a song to get started",
                    (true, false) => "Press play to start the queue",
                    (true, true) => "Add a song to get started",
                }
                .to_string(),
            ),
        };
        ui.add(egui::Label::new(title(&name, 21.0)).truncate()).on_hover_text(&name);
        ui.add(egui::Label::new(soft(artist)).truncate());
        ui.add_space(4.0);

        // Position
        let total = e.duration;
        let known = total > 0.0 && e.current.is_some();
        let now = e.position();
        let shown = self.view.seeking.map_or(now, |f| f64::from(f) * total);
        ui.horizontal(|ui| {
            let width = ui.available_width();
            ui.add_sized([48.0, 20.0], egui::Label::new(soft(format_duration(shown)).small()));
            let value = if known { (shown / total) as f32 } else { 0.0 };
            let (new, done) = theme::slider(ui, value, width - 112.0, control && known, "Position in song");
            ui.add_sized([48.0, 20.0], egui::Label::new(soft(if known { format_duration(total) } else { "–:––".into() }).small()));
            if new.is_some() {
                self.view.seeking = new;
            }
            if done {
                if let Some(f) = self.view.seeking.take() {
                    e.seek(f64::from(f) * total);
                }
            }
        });

        // Buttons in the middle, volume on the right
        let (row, _) = ui.allocate_exact_size(vec2(ui.available_width(), 56.0), Sense::hover());
        let middle = Rect::from_center_size(row.center(), vec2(168.0, 56.0));
        ui.allocate_new_ui(egui::UiBuilder::new().max_rect(middle).layout(Layout::left_to_right(Align::Center)), |ui| {
            ui.spacing_mut().item_spacing.x = 14.0;
            let has_song = e.current.is_some();
            if !control {
                ui.add_space(58.0);
            } else if theme::icon_button(ui, Icon::Previous, 44.0, "Previous song", has_song).clicked() {
                e.previous();
            }
            let tip = match (e.locally_paused, control, e.playing) {
                (true, ..) => "Rejoin the room",
                (_, true, true) => "Pause for everyone",
                (_, true, false) => "Play for everyone",
                (_, false, true) => "Pause for you only",
                (_, false, false) => "The room is paused",
            };
            let usable = if control { has_song || !e.queue.is_empty() } else { e.locally_paused || (has_song && e.playing) };
            if theme::play_button(ui, e.playing && !e.locally_paused, tip, usable).clicked() {
                e.toggle_play();
            }
            if control && theme::icon_button(ui, Icon::Next, 44.0, "Next song", has_song).clicked() {
                e.next();
            }
        });
        let right = Rect::from_min_max(pos2(middle.right() + 8.0, row.top()), row.max);
        ui.allocate_new_ui(egui::UiBuilder::new().max_rect(right).layout(Layout::right_to_left(Align::Center)), |ui| {
            let volume = self.audio.volume();
            let width = (right.width() - 44.0).clamp(40.0, 110.0);
            if let (Some(new), _) = theme::slider(ui, volume, width, true, "Volume on this computer") {
                self.view.muted_volume = None;
                self.change_volume(new);
            }
            let muted = volume == 0.0;
            let icon = if muted { Icon::Muted } else { Icon::Volume };
            if theme::icon_button(ui, icon, 34.0, if muted { "Unmute" } else { "Mute" }, true).clicked() {
                if muted {
                    let back = self.view.muted_volume.take().unwrap_or(0.7);
                    self.change_volume(back);
                } else {
                    self.view.muted_volume = Some(volume);
                    self.change_volume(0.0);
                }
            }
        });
    }

    // ---- Sidebar ----

    fn sidebar(&mut self, ui: &mut Ui, s: &mut RoomSession) {
        ui.set_min_size(ui.available_size());
        // Cut lists off exactly at the edge of the panel.
        ui.visuals_mut().clip_rect_margin = 0.0;
        let people = s.engine.peers.len() + 1;
        let waiting = if s.engine.is_authority { s.requests.len() } else { 0 };
        let tabs = [
            (Tab::Queue, if waiting > 0 { format!("Queue ({waiting} asked)") } else { "Queue".into() }),
            (Tab::Chat, if s.unread > 0 { format!("Chat ({})", s.unread) } else { "Chat".into() }),
            (Tab::People, format!("People ({people})")),
        ];
        egui::Frame::none().inner_margin(Margin { left: 12.0, right: 12.0, top: 10.0, bottom: 4.0 }).show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = 2.0;
                for (tab, label) in tabs {
                    let on = self.view.tab == tab || (tab == Tab::Queue && self.view.tab == Tab::Add);
                    let text = RichText::new(label).font(theme::semibold(14.0)).color(if on { theme::TEXT } else { theme::SOFT });
                    let fill = if on { theme::RAISED } else { Color32::TRANSPARENT };
                    if ui.add(egui::Button::new(text).fill(fill).stroke(Stroke::NONE)).clicked() {
                        self.view.tab = tab;
                        self.view.shown_row = None;
                    }
                }
            });
        });
        match self.view.tab {
            Tab::Queue => self.queue_tab(ui, s),
            Tab::Add => self.add_tab(ui, s),
            Tab::Chat => self.chat_tab(ui, s),
            Tab::People => people_tab(ui, s),
        }
    }

    fn queue_tab(&mut self, ui: &mut Ui, s: &mut RoomSession) {
        let control = s.engine.can_control();
        let mut act = None;
        self.queue_bar(ui, s, control, &mut act);
        if s.engine.is_authority && !s.requests.is_empty() {
            self.song_requests(ui, s, &mut act);
        }
        if s.engine.queue.is_empty() {
            ui.add_space(36.0);
            ui.vertical_centered(|ui| {
                ui.label(title("The queue is empty", 16.0));
                let hint = if control { "Search for a song, or paste a YouTube link or playlist." } else { "Ask for a song and the host can add it." };
                ui.label(soft(hint));
            });
        } else {
            let current = s.engine.current_index();
            let count = s.engine.queue.len();
            let mut area = egui::ScrollArea::vertical().auto_shrink(false).id_salt("queue");
            ui.spacing_mut().item_spacing.y = 0.0;
            if current.is_some() && self.view.shown_row != current {
                // Follow the song that's playing.
                let row = current.unwrap_or(0) as f32;
                area = area.vertical_scroll_offset((row * ROW - ui.available_height() * 0.3).max(0.0));
            }
            self.view.shown_row = current;
            // Only the rows on screen are drawn, however long the queue is.
            area.show_rows(ui, ROW, count, |ui, range| {
                for i in range {
                    let video = &s.engine.queue[i];
                    let state = RowState {
                        current: current == Some(i),
                        playing: s.engine.playing && !s.engine.locally_paused,
                        played: current.is_some_and(|c| i < c),
                        chosen: self.view.selecting.then(|| self.view.selected.contains(row_id(video))),
                    };
                    let (clicked, removed) = self.track_row(ui, video, state, control, control && !self.view.selecting);
                    if removed {
                        act = Some(Act::Remove(vec![row_id(video).to_string()]));
                    } else if clicked && self.view.selecting {
                        let id = row_id(video).to_string();
                        if !self.view.selected.remove(&id) {
                            self.view.selected.insert(id);
                        }
                    } else if clicked {
                        act = Some(Act::Play(video.clone()));
                    }
                }
            });
        }
        self.apply(s, act);
    }

    fn queue_bar(&mut self, ui: &mut Ui, s: &mut RoomSession, control: bool, act: &mut Option<Act>) {
        let e = &mut s.engine;
        egui::Frame::none().inner_margin(Margin::symmetric(12.0, 4.0)).show(ui, |ui| {
            ui.horizontal(|ui| {
                if self.view.selecting && control {
                    // Songs can disappear while you're choosing, because other people can remove them.
                    let ids: HashSet<&str> = e.queue.iter().map(row_id).collect();
                    self.view.selected.retain(|id| ids.contains(id.as_str()));
                    let (chosen, all) = (self.view.selected.len(), e.queue.len());
                    if ui.button(if chosen == all { "Select none" } else { "Select all" }).clicked() {
                        self.view.selected = if chosen == all { HashSet::new() } else { ids.into_iter().map(str::to_string).collect() };
                    }
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let done = theme::quiet(ui, "Done").clicked();
                        let label = if chosen > 0 { format!("Remove {chosen}") } else { "Remove".into() };
                        let remove = theme::danger(ui, &label, chosen > 0).clicked();
                        if remove {
                            *act = Some(Act::Remove(self.view.selected.drain().collect()));
                        }
                        self.view.selecting = !(done || remove);
                    });
                    return;
                }
                self.view.selecting = false;
                if theme::primary(ui, if control { "Add songs" } else { "Request a song" }, true).clicked() {
                    self.view.tab = Tab::Add;
                }
                if control || e.infinite {
                    let on = e.infinite;
                    let color = if on { theme::GREEN } else { theme::SOFT };
                    let text = RichText::new(if e.finding_song { "Finding a song" } else { "Keep playing" }).font(theme::semibold(13.5)).color(color);
                    let fill = if on { theme::mix(theme::PANEL, theme::GREEN, 0.16) } else { theme::RAISED };
                    let chip = ui
                        .add_enabled(control, egui::Button::new(text).fill(fill).stroke(Stroke::NONE).rounding(16.0))
                        .on_hover_text("When the queue runs out, keep adding songs similar to the ones in it");
                    if chip.clicked() {
                        e.toggle_infinite();
                    }
                }
                if control && !e.queue.is_empty() {
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 2.0;
                        let now = ui.input(|i| i.time);
                        if self.view.confirm_clear.is_some_and(|until| now < until) {
                            if theme::danger(ui, &format!("Clear {}?", e.queue.len()), true).clicked() {
                                self.view.confirm_clear = None;
                                e.clear_queue();
                            }
                        } else {
                            if theme::icon_button(ui, Icon::Trash, 32.0, "Clear queue", true).clicked() {
                                self.view.confirm_clear = Some(now + 4.0);
                            }
                            if theme::icon_button(ui, Icon::Select, 32.0, "Select songs", true).clicked() {
                                self.view.selecting = true;
                                self.view.selected.clear();
                            }
                        }
                    });
                }
            });
        });
    }

    fn song_requests(&mut self, ui: &mut Ui, s: &mut RoomSession, act: &mut Option<Act>) {
        let mut answered = None;
        let frame = egui::Frame::none().fill(theme::RAISED).rounding(10.0).inner_margin(10.0).outer_margin(Margin::symmetric(12.0, 4.0));
        frame.show(ui, |ui| {
            egui::ScrollArea::vertical().id_salt("requests").max_height(150.0).show(ui, |ui| {
                for (i, request) in s.requests.iter().enumerate() {
                    ui.horizontal(|ui| {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if theme::icon_button(ui, Icon::Close, 28.0, "Dismiss", true).clicked() {
                                answered = Some((i, false));
                            }
                            if theme::icon_button(ui, Icon::Plus, 28.0, "Add to queue", true).clicked() {
                                answered = Some((i, true));
                            }
                            ui.with_layout(Layout::top_down(Align::Min), |ui| {
                                ui.spacing_mut().item_spacing.y = 0.0;
                                ui.add(egui::Label::new(&request.video.title).truncate());
                                ui.add(egui::Label::new(soft(format!("{} asked for this", request.from)).small()).truncate());
                            });
                        });
                    });
                }
            });
        });
        if let Some((i, accepted)) = answered {
            let request = s.requests.remove(i);
            if accepted {
                *act = Some(Act::Add(vec![request.video]));
            }
        }
    }

    fn add_tab(&mut self, ui: &mut Ui, s: &mut RoomSession) {
        let control = s.engine.can_control();
        let mut act = None;
        let mut start = false;
        egui::Frame::none().inner_margin(Margin::symmetric(12.0, 4.0)).show(ui, |ui| {
            ui.horizontal(|ui| {
                if theme::icon_button(ui, Icon::Back, 32.0, "Back to the queue", true).clicked() {
                    self.view.tab = Tab::Queue;
                }
                let width = ui.available_width() - 82.0;
                let field = theme::field(ui, &mut self.view.query, "Song, artist or YouTube link", width);
                if self.view.query.is_empty() && self.view.results.is_none() && ui.memory(|m| m.focused().is_none()) {
                    field.request_focus();
                }
                let ready = !self.view.query.trim().is_empty() && !self.view.searching;
                start = (ui.add_enabled(ready, egui::Button::new("Search")).clicked() || theme::submitted(ui, &field)) && ready;
            });
        });
        if start {
            let query = self.view.query.trim().to_string();
            self.view.results = None;
            match parse_link(&query) {
                Some(link) => self.open_link(ui.ctx(), link),
                None => self.search(ui.ctx(), query),
            }
        }
        if self.view.searching {
            ui.add_space(24.0);
            ui.vertical_centered(|ui| {
                ui.spinner();
                ui.label(soft("Looking on YouTube"));
            });
            return;
        }
        let Some(results) = self.view.results.take() else {
            ui.add_space(24.0);
            ui.vertical_centered(|ui| ui.label(soft(if control { "You can also paste a playlist to add all of it." } else { "The host gets your request and can add it." })));
            return;
        };
        if results.is_empty() {
            ui.add_space(24.0);
            ui.vertical_centered(|ui| ui.label(soft("Nothing found. Try other words.")));
        }
        if control && results.len() > 1 && parse_link(self.view.query.trim()).is_some() {
            egui::Frame::none().inner_margin(Margin::symmetric(12.0, 4.0)).show(ui, |ui| {
                if theme::primary(ui, &format!("Add all {} songs", results.len()), true).clicked() {
                    act = Some(Act::Add(results.clone()));
                }
            });
        }
        ui.spacing_mut().item_spacing.y = 0.0;
        egui::ScrollArea::vertical().auto_shrink(false).id_salt("results").show_rows(ui, ROW, results.len(), |ui, range| {
            for video in &results[range] {
                let response = self.track_row(ui, video, RowState::default(), true, false);
                if response.0 {
                    act = Some(if control { Act::Add(vec![video.clone()]) } else { Act::Ask(video.clone()) });
                }
            }
        });
        self.view.results = Some(results);
        self.apply(s, act);
    }

    fn apply(&mut self, s: &mut RoomSession, act: Option<Act>) {
        match act {
            Some(Act::Play(video)) => s.engine.play_video(video),
            Some(Act::Remove(ids)) => s.engine.remove(ids),
            Some(Act::Ask(video)) => s.engine.request_song(video),
            Some(Act::Add(videos)) => {
                let name = videos.first().map(|v| v.title.clone()).unwrap_or_default();
                match s.engine.add_videos(videos) {
                    0 => {}
                    1 => self.toast(Tone::Good, format!("Added “{}”", shorten(&name, 50))),
                    n => self.toast(Tone::Good, format!("Added {n} songs")),
                }
            }
            None => {}
        }
    }

    /// Draws a song. Returns whether it was clicked, and whether its bin was.
    fn track_row(&mut self, ui: &mut Ui, video: &VideoItem, state: RowState, enabled: bool, removable: bool) -> (bool, bool) {
        let (rect, response) = ui.allocate_exact_size(vec2(ui.available_width(), ROW), if enabled { Sense::click() } else { Sense::hover() });
        response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, enabled, &video.title));
        let hovered = ui.rect_contains_pointer(rect);
        let painter = ui.painter().with_clip_rect(rect.intersect(ui.clip_rect()));
        let inner = rect.shrink2(vec2(8.0, 2.0));
        if state.current || state.chosen == Some(true) || (enabled && (hovered || response.has_focus())) {
            painter.rect_filled(inner, 10.0, theme::RAISED);
        }
        let dim = if state.played && !hovered { 0.5 } else { 0.0 };
        let art = Rect::from_min_size(inner.min + vec2(6.0, 6.0), vec2(78.0, 44.0));
        let picture = self.thumbnails.small(ui.ctx(), &video.id);
        theme::picture(&painter, art, picture.as_ref().map(|p| &p.texture), 6.0);
        if dim > 0.0 {
            painter.rect_filled(art, 6.0, theme::PANEL.gamma_multiply(dim));
        }
        if let Some(chosen) = state.chosen {
            painter.rect_filled(art, 6.0, Color32::from_black_alpha(120));
            let mark = Rect::from_center_size(art.center(), Vec2::splat(22.0));
            if chosen {
                painter.rect_filled(mark, 6.0, theme::RED_DEEP);
                theme::draw_icon(&painter, Icon::Select, mark, Color32::WHITE);
            } else {
                painter.rect_stroke(mark, 6.0, Stroke::new(1.6_f32, theme::TEXT));
            }
        } else if state.current {
            painter.rect_filled(art, 6.0, Color32::from_black_alpha(130));
            let time = ui.input(|i| i.time) as f32;
            for i in 0..3 {
                let phase = (time * 5.0 + i as f32 * 1.9).sin().abs();
                let height = if state.playing { 5.0 + 13.0 * phase } else { 5.0 };
                let x = art.center().x - 9.0 + i as f32 * 7.0;
                let bar = Rect::from_min_max(pos2(x, art.center().y + 9.0 - height), pos2(x + 4.0, art.center().y + 9.0));
                painter.rect_filled(bar, 1.0, theme::TEXT);
            }
        }

        let bin = Rect::from_center_size(pos2(inner.right() - 20.0, inner.center().y), Vec2::splat(30.0));
        let show_bin = removable && (hovered || response.has_focus());
        let mut right = inner.right() - 8.0;
        if show_bin {
            right = bin.left() - 4.0;
        } else if let Some(length) = video.duration_sec.filter(|d| *d > 0.0) {
            let text = painter.text(pos2(right, inner.center().y), egui::Align2::RIGHT_CENTER, format_duration(length), theme::regular(12.5), theme::SOFT);
            right = text.left() - 8.0;
        }
        let left = art.right() + 12.0;
        let color = |c| theme::mix(c, theme::PANEL, dim);
        let name = if state.current { theme::RED } else { theme::TEXT };
        theme::line(&painter, pos2(left, inner.top() + 8.0), right - left, &video.title, theme::semibold(14.0), color(name));
        let mut x = left;
        if video.added_by_infinite == Some(true) {
            theme::draw_icon(&painter, Icon::Endless, Rect::from_center_size(pos2(x + 7.0, inner.top() + 38.0), Vec2::splat(14.0)), color(theme::SOFT));
            x += 20.0;
        }
        theme::line(&painter, pos2(x, inner.top() + 29.0), right - x, &video.channel, theme::regular(13.0), color(theme::SOFT));

        let mut removed = false;
        if show_bin {
            // Not `allocate_new_ui`, which would make the next row start below the bin.
            let mut ui = ui.new_child(egui::UiBuilder::new().max_rect(bin));
            removed = theme::icon_button(&mut ui, Icon::Trash, 30.0, "Remove from queue", true).clicked();
        }
        let clicked = enabled && response.on_hover_cursor(CursorIcon::PointingHand).clicked();
        (clicked && !removed, removed)
    }

    fn chat_tab(&mut self, ui: &mut Ui, s: &mut RoomSession) {
        s.unread = 0;
        let mut send = false;
        let frame = egui::Frame::none().inner_margin(Margin::same(12.0));
        egui::TopBottomPanel::bottom("chat-box").frame(frame).show_separator_line(false).show_inside(ui, |ui| {
            ui.horizontal(|ui| {
                let field = theme::field(ui, &mut self.view.chat, "Say something", ui.available_width() - 72.0);
                let pressed = ui.add_enabled(!self.view.chat.trim().is_empty(), egui::Button::new("Send")).clicked();
                let entered = theme::submitted(ui, &field);
                if pressed || entered {
                    send = true;
                    field.request_focus();
                }
            });
        });
        if send && s.send_chat(&self.view.chat) {
            self.view.chat.clear();
        }
        if s.chat.is_empty() {
            ui.add_space(36.0);
            ui.vertical_centered(|ui| {
                ui.label(title("No messages yet", 16.0));
                ui.label(soft("Messages disappear when you leave the room."));
            });
            return;
        }
        egui::ScrollArea::vertical().id_salt("chat").auto_shrink(false).stick_to_bottom(true).show(ui, |ui| {
            egui::Frame::none().inner_margin(Margin::symmetric(16.0, 4.0)).show(ui, |ui| {
                for (i, message) in s.chat.iter().enumerate() {
                    let same = i > 0 && s.chat[i - 1].user == message.user && s.chat[i - 1].from_me == message.from_me;
                    if !same {
                        ui.add_space(8.0);
                        ui.horizontal(|ui| {
                            let color = if message.from_me { theme::RED } else { theme::TEXT };
                            ui.label(RichText::new(if message.from_me { "You" } else { &message.user }).font(theme::semibold(13.5)).color(color));
                            ui.label(soft(&message.timestamp).small());
                        });
                    }
                    ui.add(egui::Label::new(&message.text).wrap().selectable(true));
                }
            });
        });
    }
}

#[derive(Default, Clone, Copy)]
struct RowState {
    current: bool,
    playing: bool,
    played: bool,
    /// `None` when not selecting.
    chosen: Option<bool>,
}

fn shorten(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    text.chars().take(max - 1).chain(['…']).collect()
}

fn people_tab(ui: &mut Ui, s: &mut RoomSession) {
    let e = &s.engine;
    let mut change = None;
    let role = |id: &str, identity: &str| {
        if id == e.owner_id() {
            Some("Host")
        } else if e.acting_host.as_ref().is_some_and(|h| h.peer_id == id) {
            Some("Standing in for the host")
        } else if e.remotes.contains(identity) {
            Some("Can control")
        } else {
            None
        }
    };
    egui::ScrollArea::vertical().id_salt("people").auto_shrink(false).show(ui, |ui| {
        egui::Frame::none().inner_margin(Margin::symmetric(16.0, 6.0)).show(ui, |ui| {
            if e.owner_away {
                let text = if e.is_authority { "The host is away, so you’re keeping the room going." } else { "The host is away. The room carries on." };
                ui.label(soft(text));
                ui.add_space(6.0);
            }
            let me = e.me().clone();
            for (person, is_me) in std::iter::once((&me, true)).chain(e.peers.iter().map(|p| (p, false))) {
                ui.horizontal(|ui| {
                    let (dot, _) = ui.allocate_exact_size(Vec2::splat(36.0), Sense::hover());
                    ui.painter().circle_filled(dot.center(), 18.0, theme::RAISED);
                    let initial = person.username.chars().next().unwrap_or('?').to_uppercase().to_string();
                    theme::centered(ui.painter(), dot, &initial, theme::semibold(15.0), theme::TEXT);
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if e.is_authority && !is_me && person.peer_id != e.owner_id() {
                            let has = e.remotes.contains(&person.user_email);
                            if ui.button(if has { "Take back control" } else { "Give control" }).clicked() {
                                change = Some((person.user_email.clone(), !has));
                            }
                        }
                        ui.with_layout(Layout::top_down(Align::Min), |ui| {
                            ui.spacing_mut().item_spacing.y = 0.0;
                            let role = role(&person.peer_id, &person.user_email);
                            if role.is_none() {
                                ui.add_space(8.0);
                            }
                            let name = if is_me { format!("{} (you)", person.username) } else { person.username.clone() };
                            ui.add(egui::Label::new(RichText::new(name).font(theme::semibold(14.5))).truncate());
                            if let Some(role) = role {
                                ui.label(soft(role).small());
                            }
                        });
                    });
                });
                ui.add_space(6.0);
            }
            if e.peers.is_empty() {
                ui.add_space(12.0);
                ui.label(soft("Only you so far. Use “Copy invite” to bring someone in."));
            }
        });
    });
    if let Some((identity, value)) = change {
        s.engine.set_remote(identity, value);
    }
}

/// The logo's two play triangles, used as an instrument: the outline is the room, the solid
/// one is you. They sit apart while you're off and close up as you come into sync.
fn sync_badge(ui: &mut Ui, s: &mut RoomSession) {
    let e = &s.engine;
    let label = match (s.connected, e.is_syncing()) {
        (false, _) if s.is_first_connection() => "Connecting",
        (false, _) => "Reconnecting",
        (_, true) => "Syncing",
        _ => match e.health {
            Health::Idle => "Nothing playing",
            Health::Host => "You set the time",
            Health::Synced => "In sync",
            Health::Adjusting => "Catching up",
            Health::Loading => "Loading the song",
            Health::Paused => "Paused together",
            Health::Detached => "Paused for you only",
            Health::Failed => "Can’t play this song",
        },
    };
    let settled = matches!(e.health, Health::Host | Health::Synced | Health::Paused);
    let color = match (s.connected, e.health) {
        (true, Health::Idle) => theme::SOFT,
        (true, _) if settled => theme::GREEN,
        _ => theme::AMBER,
    };
    let gap = match (s.connected, e.drift_ms) {
        (false, _) => -7.0,
        (_, Some(ms)) => (-ms / 1000.0 * 6.0).clamp(-7.0, 7.0) as f32,
        (_, None) if settled || e.health == Health::Idle => 0.0,
        _ => -5.0,
    };
    let mut tip = String::new();
    if let Some(ms) = e.drift_ms {
        tip += &format!("{} ms {} the room. ", ms.abs().round(), if ms >= 0.0 { "behind" } else { "ahead of" });
    }
    if let Some(rtt) = e.rtt() {
        tip += &format!("{} ms to the host and back. ", rtt.round());
    }
    tip += "Click to sync now.";

    let galley = ui.painter().layout_no_wrap(label.into(), theme::semibold(13.5), color);
    let size = vec2(galley.size().x + 58.0, 32.0);
    let enabled = s.connected && !e.is_syncing();
    let (rect, response) = ui.allocate_exact_size(size, if enabled { Sense::click() } else { Sense::hover() });
    response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, enabled, label));
    let lit = enabled && (response.hovered() || response.has_focus());
    let painter = ui.painter();
    painter.rect_filled(rect, 16.0, theme::mix(theme::INK, color, if lit { 0.26 } else { 0.16 }));
    let origin = pos2(rect.left() + 18.0, rect.center().y);
    let triangle = |dx: f32| vec![origin + vec2(dx, -6.0), origin + vec2(dx + 11.0, 0.0), origin + vec2(dx, 6.0)];
    let gap = ui.ctx().animate_value_with_time("sync-gap".into(), gap, 0.3);
    painter.add(egui::Shape::closed_line(triangle(0.0), Stroke::new(1.4_f32, theme::mix(theme::INK, color, 0.6))));
    painter.add(egui::Shape::convex_polygon(triangle(gap), color, Stroke::NONE));
    painter.galley(pos2(rect.left() + 42.0, rect.center().y - galley.size().y / 2.0), galley, color);
    if response.on_hover_text(tip).clicked() {
        s.engine.resync();
    }
}
