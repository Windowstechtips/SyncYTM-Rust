//! Signing in, and choosing a room.

use crate::app::{modal, Event, SyncYtmApp};
use crate::engine::Tone;
use crate::models::Room;
use crate::supabase::room_id_from;
use crate::theme::{self, soft, title, Icon};
use egui::{self, pos2, vec2, Align, CursorIcon, Layout, Margin, Rect, RichText, Sense, Vec2};
use std::collections::HashMap;
use std::time::Instant;

#[derive(Default)]
pub struct AuthForm {
    pub email: String,
    pub password: String,
    pub username: String,
    pub signing_up: bool,
    pub busy: bool,
    pub message: Option<(Tone, String)>,
}

#[derive(Default)]
pub struct Lobby {
    pub rooms: Option<Vec<Room>>,
    pub counts: HashMap<String, usize>,
    pub loading: bool,
    pub opening: bool,
    pub failed: bool,
    pub refreshed: Option<Instant>,
    pub link: String,
}

pub enum Dialog {
    Create { name: String, private: bool, password: String },
    Password { room: Box<Room>, typed: String, wrong: bool },
}

fn page() -> egui::CentralPanel {
    egui::CentralPanel::default().frame(egui::Frame::none().fill(theme::INK).inner_margin(Margin::symmetric(24.0, 16.0)))
}

/// Lay things out in a centred column of at most `width`.
fn column(ui: &mut egui::Ui, width: f32, add: impl FnOnce(&mut egui::Ui, f32)) {
    let width = width.min(ui.available_width());
    let margin = ((ui.available_width() - width) / 2.0).max(0.0);
    ui.horizontal_top(|ui| {
        ui.add_space(margin);
        ui.vertical(|ui| {
            ui.set_width(width);
            add(ui, width);
        });
    });
}

pub fn logo(ui: &mut egui::Ui, size: f32) {
    let texture = ui.ctx().memory(|m| m.data.get_temp::<egui::TextureHandle>("logo".into()));
    let texture = texture.or_else(|| {
        let image = image::load_from_memory(include_bytes!("../assets/icon.png")).ok()?.thumbnail(128, 128).to_rgba8();
        let size = [image.width() as usize, image.height() as usize];
        let image = egui::ColorImage::from_rgba_unmultiplied(size, image.as_raw());
        let texture = ui.ctx().load_texture("logo", image, egui::TextureOptions::LINEAR);
        ui.ctx().memory_mut(|m| m.data.insert_temp("logo".into(), texture.clone()));
        Some(texture)
    });
    if let Some(texture) = texture {
        ui.add(egui::Image::new((texture.id(), Vec2::splat(size))));
    }
}

impl SyncYtmApp {
    pub fn ui_auth(&mut self, ctx: &egui::Context) {
        page().show(ctx, |ui| {
            egui::ScrollArea::vertical().auto_shrink(false).show(ui, |ui| {
                ui.add_space(((ui.available_height() - 430.0) / 2.0).max(12.0));
                column(ui, 340.0, |ui, width| self.auth_form(ui, width));
            });
        });
    }

    fn auth_form(&mut self, ui: &mut egui::Ui, width: f32) {
        let form = &mut self.auth;
        logo(ui, 56.0);
        ui.add_space(6.0);
        ui.label(title("Listen together, in sync", 26.0));
        ui.label(soft(if form.signing_up { "Create an account to start a room." } else { "Sign in to join your friends." }));
        ui.add_space(14.0);

        let mut submit = false;
        if form.signing_up {
            ui.label("Username");
            let username = theme::field(ui, &mut form.username, "What others will see", width);
            submit |= theme::submitted(ui, &username);
        }
        ui.label("Email");
        let email = theme::field(ui, &mut form.email, "", width);
        submit |= theme::submitted(ui, &email);
        ui.label("Password");
        let password = theme::password(ui, &mut form.password, "", width);
        submit |= theme::submitted(ui, &password);

        if let Some((tone, text)) = &form.message {
            let color = if *tone == Tone::Good { theme::GREEN } else { theme::AMBER };
            ui.add_space(4.0);
            ui.label(RichText::new(text).color(color));
        }
        ui.add_space(10.0);
        let filled = !form.email.trim().is_empty() && !form.password.is_empty() && (!form.signing_up || form.username.trim().chars().count() >= 3);
        let label = match (form.busy, form.signing_up) {
            (true, _) => "One moment",
            (_, true) => "Create account",
            _ => "Sign in",
        };
        submit |= theme::primary(ui, label, filled && !form.busy).clicked();
        ui.horizontal(|ui| {
            ui.label(soft(if form.signing_up { "Have an account?" } else { "New here?" }));
            if ui.link(if form.signing_up { "Sign in" } else { "Create an account" }).clicked() {
                form.signing_up = !form.signing_up;
                form.message = None;
            }
        });

        if submit && filled && !form.busy {
            form.busy = true;
            form.message = None;
            let (email, password, name) = (form.email.trim().to_string(), form.password.clone(), form.username.trim().to_string());
            let (supabase, signing_up) = (self.supabase.clone(), form.signing_up);
            self.spawn(ui.ctx(), async move {
                if signing_up {
                    Event::SignedUp(supabase.signup(&email, &password, &name).await)
                } else {
                    Event::SignedIn(supabase.login(&email, &password).await)
                }
            });
        }
    }

    pub fn ui_lobby(&mut self, ctx: &egui::Context) {
        page().show(ctx, |ui| {
            egui::ScrollArea::vertical().auto_shrink(false).show(ui, |ui| column(ui, 860.0, |ui, width| self.lobby_page(ui, width)));
        });
        self.ui_dialog(ctx);
    }

    fn lobby_page(&mut self, ui: &mut egui::Ui, width: f32) {
        let Some((my_id, my_name)) = self.me.as_ref().map(|m| (m.id.clone(), m.username.clone())) else { return };
        let ctx = ui.ctx().clone();
        ui.horizontal(|ui| {
            logo(ui, 34.0);
            ui.label(title("SyncYTM", 20.0));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if theme::quiet(ui, "Sign out").clicked() {
                    self.sign_out();
                }
                if theme::icon_button(ui, Icon::Settings, 34.0, "Settings", true).clicked() {
                    self.open_settings(&ctx);
                }
                ui.label(soft(my_name));
            });
        });

        ui.add_space(14.0);
        ui.horizontal(|ui| {
            let field = theme::field(ui, &mut self.lobby.link, "Paste an invite link", width - 110.0);
            let room = room_id_from(&self.lobby.link);
            let pressed = ui.add_enabled(room.is_some() && !self.lobby.opening, egui::Button::new("Join room")).clicked();
            if pressed || theme::submitted(ui, &field) {
                match room {
                    Some(id) => {
                        self.lobby.link.clear();
                        self.open_room(&ctx, id);
                    }
                    None if !self.lobby.link.trim().is_empty() => self.toast(Tone::Bad, "That isn’t a SyncYTM invite link."),
                    None => {}
                }
            }
        });

        if self.lobby.failed {
            ui.add_space(8.0);
            ui.horizontal(|ui| {
                ui.label(RichText::new("Couldn’t load the rooms.").color(theme::AMBER));
                if ui.button("Try again").clicked() {
                    self.refresh_rooms(&ctx);
                }
            });
        }

        let rooms = self.lobby.rooms.clone();
        let count = |room: &Room| self.lobby.counts.get(&room.id).copied().unwrap_or(0);
        let (mine, mut others): (Vec<Room>, Vec<Room>) = rooms.iter().flatten().cloned().partition(|r| r.host_id == my_id);
        others.retain(|r| count(r) > 0);
        others.sort_by_key(|r| std::cmp::Reverse(count(r)));

        ui.add_space(18.0);
        ui.horizontal(|ui| {
            ui.label(title("Your rooms", 18.0));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if theme::primary(ui, "Create room", true).clicked() {
                    self.dialog = Some(Dialog::Create { name: String::new(), private: false, password: String::new() });
                }
            });
        });
        self.room_list(ui, &mine, width, rooms.is_none(), "Create a room, then send its link to your friends.");

        ui.add_space(18.0);
        ui.label(title("Rooms playing now", 18.0));
        self.room_list(ui, &others, width, rooms.is_none(), "No one else is listening right now. Start a room and invite someone.");
    }

    fn room_list(&mut self, ui: &mut egui::Ui, rooms: &[Room], width: f32, loading: bool, empty: &str) {
        ui.add_space(4.0);
        if rooms.is_empty() {
            egui::Frame::none().fill(theme::PANEL).rounding(12.0).inner_margin(20.0).show(ui, |ui| {
                ui.set_width(width - 40.0);
                ui.label(soft(if loading { "Loading rooms" } else { empty }));
            });
            return;
        }
        for room in rooms {
            let (rect, response) = ui.allocate_exact_size(vec2(width, 68.0), Sense::click());
            response.widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, &room.name));
            if !ui.is_rect_visible(rect) {
                continue;
            }
            let lit = response.hovered() || response.has_focus();
            let painter = ui.painter().with_clip_rect(rect.intersect(ui.clip_rect()));
            painter.rect_filled(rect, 12.0, if lit { theme::RAISED } else { theme::PANEL });
            let art = Rect::from_min_size(rect.min + vec2(8.0, 8.0), vec2(92.0, 52.0));
            let picture = room.current_video.as_ref().and_then(|v| self.thumbnails.small(ui.ctx(), &v.id));
            theme::picture(&painter, art, picture.as_ref().map(|p| &p.texture), 8.0);

            let people = self.lobby.counts.get(&room.id).copied().unwrap_or(0);
            let (text, color) = if people > 0 { (format!("{people} listening"), theme::GREEN) } else { ("Empty".into(), theme::SOFT) };
            let status = painter.text(rect.right_center() - vec2(18.0, 0.0), egui::Align2::RIGHT_CENTER, text, theme::regular(13.5), color);
            let left = art.right() + 14.0;
            let room_for_text = status.left() - left - 40.0;
            let name = theme::line(&painter, pos2(left, rect.top() + 13.0), room_for_text, &room.name, theme::semibold(15.5), theme::TEXT);
            if room.is_private {
                let lock = Rect::from_center_size(pos2(name.right() + 14.0, name.center().y), Vec2::splat(11.0));
                theme::draw_icon(&painter, Icon::Lock, lock, theme::SOFT);
            }
            let song = room.current_video.as_ref().map_or("Nothing played yet", |v| v.title.as_str());
            theme::line(&painter, pos2(left, rect.top() + 36.0), room_for_text, song, theme::regular(13.5), theme::SOFT);

            if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                self.open_room(ui.ctx(), room.id.clone());
            }
        }
    }

    fn ui_dialog(&mut self, ctx: &egui::Context) {
        let Some(mut dialog) = self.dialog.take() else { return };
        let mut enter = None;
        let mut create = None;
        let open = match &mut dialog {
            Dialog::Create { name, private, password } => modal(ctx, "Create a room", 360.0, |ui| {
                ui.label("Room name");
                let field = theme::field(ui, name, "Friday night listening", 360.0);
                if name.is_empty() && ui.memory(|m| m.focused().is_none()) {
                    field.request_focus();
                }
                let mut submit = theme::submitted(ui, &field);
                ui.add_space(4.0);
                ui.checkbox(private, "Ask for a password to join");
                if *private {
                    let field = theme::password(ui, password, "Password", 360.0);
                    submit |= theme::submitted(ui, &field);
                }
                ui.add_space(10.0);
                let ready = !name.trim().is_empty() && (!*private || !password.is_empty()) && !self.lobby.opening;
                submit |= theme::primary(ui, "Create room", ready).clicked();
                if submit && ready {
                    create = Some((name.trim().to_string(), private.then(|| password.clone())));
                }
            }),
            Dialog::Password { room, typed, wrong } => modal(ctx, &room.name, 360.0, |ui| {
                ui.label(soft("This room is private. Ask the host for the password."));
                let field = theme::password(ui, typed, "Password", 360.0);
                if typed.is_empty() && ui.memory(|m| m.focused().is_none()) {
                    field.request_focus();
                }
                if field.changed() {
                    *wrong = false;
                }
                let submit = theme::submitted(ui, &field);
                if *wrong {
                    ui.label(RichText::new("That’s not the password.").color(theme::AMBER));
                }
                ui.add_space(8.0);
                if theme::primary(ui, "Join room", !typed.is_empty()).clicked() || (submit && !typed.is_empty()) {
                    if room.password_hash.as_deref() == Some(typed.as_str()) {
                        enter = Some(room.clone());
                    } else {
                        *wrong = true;
                    }
                }
            }),
        };
        if let Some(room) = enter {
            self.enter(&room);
            return;
        }
        if let (Some((name, password)), Some(me)) = (create, &self.me) {
            self.lobby.opening = true;
            let (supabase, id) = (self.supabase.clone(), me.id.clone());
            self.spawn(ctx, async move {
                Event::Opened { result: supabase.create_room(&id, &name, password.as_deref()).await, ask_password: false }
            });
        }
        if open {
            self.dialog = Some(dialog);
        }
    }
}
