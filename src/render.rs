//! Draws the interface on the processor.
//!
//! A graphics driver costs a program 40 MB or more before it has drawn anything. This window
//! is flat shapes, text and a few pictures, and most of the time only the position bar moves,
//! so it is repainted in small pieces instead. Colours are blended like egui's own renderers.

use egui::epaint::{ClippedPrimitive, ImageData, Primitive, Vertex};
use egui::{Color32, Mesh, Pos2, Rect, TextureId, TexturesDelta};
use std::collections::{HashMap, HashSet};

const MAX_AREAS: usize = 8;

/// A rectangle of whole pixels. The right and bottom edges are not part of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Area {
    pub left: i32,
    pub top: i32,
    pub right: i32,
    pub bottom: i32,
}

impl Area {
    fn around(rect: Rect, scale: f32) -> Self {
        Self {
            left: (rect.left() * scale).floor() as i32,
            top: (rect.top() * scale).floor() as i32,
            right: (rect.right() * scale).ceil() as i32,
            bottom: (rect.bottom() * scale).ceil() as i32,
        }
    }

    /// Like egui's renderers, which round the edges of clip rectangles.
    fn clip(rect: Rect, scale: f32) -> Self {
        let r = |v: f32| (v * scale).round() as i32;
        Self { left: r(rect.left()), top: r(rect.top()), right: r(rect.right()), bottom: r(rect.bottom()) }
    }

    fn and(self, o: Self) -> Self {
        Self { left: self.left.max(o.left), top: self.top.max(o.top), right: self.right.min(o.right), bottom: self.bottom.min(o.bottom) }
    }

    fn with(self, o: Self) -> Self {
        Self { left: self.left.min(o.left), top: self.top.min(o.top), right: self.right.max(o.right), bottom: self.bottom.max(o.bottom) }
    }

    fn is_empty(self) -> bool {
        self.left >= self.right || self.top >= self.bottom
    }

    fn size(self) -> i64 {
        i64::from(self.right - self.left) * i64::from(self.bottom - self.top)
    }
}

/// Add an area, joining it with one that is close by. Keeps the list short.
fn add_area(areas: &mut Vec<Area>, area: Area) {
    if area.is_empty() {
        return;
    }
    let waste = |a: Area| a.with(area).size() - a.size() - area.size();
    match areas.iter().enumerate().min_by_key(|(_, a)| waste(**a)).map(|(i, a)| (i, waste(*a))) {
        Some((i, extra)) if extra <= 2000 || areas.len() >= MAX_AREAS => {
            let joined = areas.swap_remove(i).with(area);
            add_area(areas, joined);
        }
        _ => areas.push(area),
    }
}

enum Pixels {
    /// Text and shapes only need how solid each pixel is.
    Coverage(Vec<u8>),
    Color(Vec<Color32>),
}

struct Texture {
    width: usize,
    height: usize,
    pixels: Pixels,
}

impl Texture {
    fn new(image: &ImageData) -> Self {
        let [width, height] = image.size();
        let pixels = match image {
            ImageData::Color(image) => Pixels::Color(image.pixels.clone()),
            ImageData::Font(image) => Pixels::Coverage(image.srgba_pixels(None).map(|c| c.a()).collect()),
        };
        Self { width, height, pixels }
    }

    fn update(&mut self, [x, y]: [usize; 2], image: &ImageData) {
        let part = Self::new(image);
        for row in 0..part.height.min(self.height.saturating_sub(y)) {
            let count = part.width.min(self.width.saturating_sub(x));
            let (to, from) = ((y + row) * self.width + x, row * part.width);
            match (&mut self.pixels, &part.pixels) {
                (Pixels::Coverage(a), Pixels::Coverage(b)) => a[to..to + count].copy_from_slice(&b[from..from + count]),
                (Pixels::Color(a), Pixels::Color(b)) => a[to..to + count].copy_from_slice(&b[from..from + count]),
                _ => {}
            }
        }
    }

    /// Smoothly sampled at a position in 256ths of a pixel, 0 to 255 per channel.
    #[inline(always)]
    fn sample(&self, x: i32, y: i32) -> [u32; 4] {
        let x = x.clamp(0, (self.width as i32 - 1) << 8) as usize;
        let y = y.clamp(0, (self.height as i32 - 1) << 8) as usize;
        let (fx, fy) = ((x & 255) as u32, (y & 255) as u32);
        let at = (y >> 8) * self.width + (x >> 8);
        let right = usize::from(fx > 0);
        let below = if fy > 0 { self.width } else { 0 };
        match &self.pixels {
            Pixels::Coverage(p) => {
                let get = |i: usize| u32::from(p[i]);
                let (a, b) = if fx | fy == 0 {
                    (get(at) << 8, 0)
                } else {
                    let row = |i: usize| get(i) * (256 - fx) + get(i + right) * fx;
                    (row(at), row(at + below))
                };
                [if fy == 0 { a >> 8 } else { (a * (256 - fy) + b * fy) >> 16 }; 4]
            }
            Pixels::Color(p) => {
                // Two channels at a time, each with room to grow.
                let split = |i: usize| {
                    let c = u32::from_le_bytes(p[i].to_array());
                    (c & 0x00ff_00ff, (c >> 8) & 0x00ff_00ff)
                };
                let mix = |a: (u32, u32), b: (u32, u32), t: u32| {
                    let one = |a: u32, b: u32| ((a * (256 - t) + b * t) >> 8) & 0x00ff_00ff;
                    (one(a.0, b.0), one(a.1, b.1))
                };
                let top = mix(split(at), split(at + right), fx);
                let (rb, ga) = if fy == 0 { top } else { mix(top, mix(split(at + below), split(at + below + right), fx), fy) };
                [rb & 255, ga & 255, rb >> 16, ga >> 16]
            }
        }
    }
}

#[derive(Default)]
pub struct Renderer {
    textures: HashMap<TextureId, Texture>,
    /// Changed since the last `paint`.
    replaced: HashSet<TextureId>,
    shown: Vec<ClippedPrimitive>,
    size: (u32, u32),
    scale: f32,
}

impl Renderer {
    /// Repaint everything next time, because the window's contents were lost.
    pub fn forget(&mut self) {
        self.size = (0, 0);
        self.shown = Vec::new();
    }

    /// Take in new pictures and letters. Call before `paint`, also when nothing is painted.
    pub fn set_textures(&mut self, textures: &TexturesDelta) {
        for (id, delta) in &textures.set {
            match (delta.pos, self.textures.get_mut(id)) {
                (Some(pos), Some(texture)) => {
                    texture.update(pos, &delta.image);
                    // New letters are only used by shapes that changed too.
                    if matches!(delta.image, ImageData::Color(_)) {
                        self.replaced.insert(*id);
                    }
                }
                _ => {
                    self.textures.insert(*id, Texture::new(&delta.image));
                    self.replaced.insert(*id);
                }
            }
        }
    }

    /// Call after `paint`.
    pub fn free_textures(&mut self, textures: &TexturesDelta) {
        for id in &textures.free {
            self.textures.remove(id);
        }
    }

    /// Bring `buffer` up to date and return the areas that changed.
    pub fn paint(&mut self, buffer: &mut [u32], size: (u32, u32), scale: f32, background: Color32, primitives: Vec<ClippedPrimitive>) -> Vec<Area> {
        let replaced = std::mem::take(&mut self.replaced);
        let screen = Area { left: 0, top: 0, right: size.0 as i32, bottom: size.1 as i32 };
        let areas = if self.size == size && self.scale == scale {
            self.changes(&primitives, &replaced, scale, screen)
        } else {
            vec![screen]
        };
        for area in &areas {
            for y in area.top..area.bottom {
                let row = y as usize * size.0 as usize;
                buffer[row + area.left as usize..row + area.right as usize].fill(pack(background));
            }
            for primitive in &primitives {
                let clip = Area::clip(primitive.clip_rect, scale).and(*area);
                if let (false, Primitive::Mesh(mesh)) = (clip.is_empty(), &primitive.primitive) {
                    if let Some(texture) = self.textures.get(&mesh.texture_id) {
                        draw_mesh(buffer, size.0 as usize, mesh, texture, clip, scale);
                    }
                }
            }
        }

        self.shown = primitives;
        self.size = size;
        self.scale = scale;
        areas
    }

    fn changes(&self, new: &[ClippedPrimitive], replaced: &HashSet<TextureId>, scale: f32, screen: Area) -> Vec<Area> {
        let mut areas = Vec::new();
        let mut add = |rect: Rect, clip: Rect| {
            // One extra pixel for soft edges.
            add_area(&mut areas, Area::around(rect.expand(1.0 / scale), scale).and(Area::clip(clip, scale)).and(screen));
        };
        for i in 0..new.len().max(self.shown.len()) {
            let (a, b) = (self.shown.get(i), new.get(i));
            if let (Some(a), Some(b)) = (a, b) {
                if let (Primitive::Mesh(ma), Primitive::Mesh(mb)) = (&a.primitive, &b.primitive) {
                    let comparable = a.clip_rect == b.clip_rect
                        && ma.texture_id == mb.texture_id
                        && ma.indices.len() == mb.indices.len()
                        && !replaced.contains(&mb.texture_id);
                    if comparable {
                        for (ta, tb) in ma.indices.chunks_exact(3).zip(mb.indices.chunks_exact(3)) {
                            let (va, vb) = (corners(ma, ta), corners(mb, tb));
                            if va != vb {
                                add(bounds(&va).union(bounds(&vb)), a.clip_rect);
                            }
                        }
                        continue;
                    }
                }
            }
            for primitive in [a, b].into_iter().flatten() {
                if let Primitive::Mesh(mesh) = &primitive.primitive {
                    add(mesh.calc_bounds(), primitive.clip_rect);
                }
            }
        }
        areas
    }
}

fn corners(mesh: &Mesh, triangle: &[u32]) -> [Vertex; 3] {
    [0, 1, 2].map(|i| mesh.vertices[triangle[i] as usize])
}

fn bounds(v: &[Vertex; 3]) -> Rect {
    Rect::from_points(&v.map(|v| v.pos))
}

fn pack(c: Color32) -> u32 {
    u32::from(c.r()) << 16 | u32::from(c.g()) << 8 | u32::from(c.b())
}

/// `a * b / 255` for two values from 0 to 255.
#[inline(always)]
fn mul(a: u32, b: u32) -> u32 {
    (a * b * 257 + 32768) >> 16
}

/// Put a colour with premultiplied alpha (all 0 to 255) over a pixel.
#[inline(always)]
fn blend(pixel: &mut u32, [r, g, b, a]: [u32; 4]) {
    if a >= 255 {
        *pixel = r << 16 | g << 8 | b;
        return;
    }
    let keep = 255 - a;
    let mix = |shift: u32, c: u32| (mul((*pixel >> shift) & 255, keep) + c).min(255) << shift;
    *pixel = mix(16, r) | mix(8, g) | mix(0, b);
}

fn draw_mesh(buffer: &mut [u32], width: usize, mesh: &Mesh, texture: &Texture, clip: Area, scale: f32) {
    for triangle in mesh.indices.chunks_exact(3) {
        let v = corners(mesh, triangle);
        draw_triangle(buffer, width, v.map(|v| Pos2::new(v.pos.x * scale, v.pos.y * scale)), &v, texture, clip);
    }
}

fn draw_triangle(buffer: &mut [u32], width: usize, p: [Pos2; 3], v: &[Vertex; 3], texture: &Texture, clip: Area) {
    let area = (p[1].x - p[0].x) * (p[2].y - p[0].y) - (p[2].x - p[0].x) * (p[1].y - p[0].y);
    if area == 0.0 || !area.is_finite() {
        return;
    }
    let low = p.iter().map(|p| p.y).fold(f32::INFINITY, f32::min);
    let high = p.iter().map(|p| p.y).fold(f32::NEG_INFINITY, f32::max);
    // A pixel belongs to the triangle that holds its centre, so neighbours never overlap.
    let first = ((low - 0.5).ceil() as i32).max(clip.top);
    let last = ((high - 0.5).ceil() as i32).min(clip.bottom);
    if first >= last {
        return;
    }

    let flat_color = v[0].color == v[1].color && v[1].color == v[2].color;
    let flat_texture = v[0].uv == v[1].uv && v[1].uv == v[2].uv;
    if flat_color && v[0].color == Color32::TRANSPARENT {
        return;
    }
    let (width_256, height_256) = (texture.width as f32 * 256.0, texture.height as f32 * 256.0);
    let texel = |u: f32, v: f32| texture.sample((u * width_256 - 127.5).floor() as i32, (v * height_256 - 127.5).floor() as i32);
    let white = texel(v[0].uv.x, v[0].uv.y);
    // How a value given at the three corners changes per pixel.
    let slope = |a: f32, b: f32, c: f32| {
        let dx = ((b - a) * (p[2].y - p[0].y) - (c - a) * (p[1].y - p[0].y)) / area;
        let dy = ((c - a) * (p[1].x - p[0].x) - (b - a) * (p[2].x - p[0].x)) / area;
        (a, dx, dy)
    };
    let colors = v.map(|v| v.color.to_array().map(f32::from));
    let color = [0, 1, 2, 3].map(|i| slope(colors[0][i], colors[1][i], colors[2][i]));
    let u = slope(v[0].uv.x, v[1].uv.x, v[2].uv.x);
    let w = slope(v[0].uv.y, v[1].uv.y, v[2].uv.y);
    let tint = v[0].color.to_array().map(u32::from);
    let untinted = flat_color && tint == [255; 4];
    // Pictures and letters are never turned, so each line of them lies on one line of the texture.
    let level = w.1.abs() * width as f32 * height_256 < 0.01;
    // Colours that only change from top to bottom.
    let rows = flat_texture && color.iter().all(|c| c.1.abs() * (width as f32) < 0.01);

    for y in first..last {
        let cy = y as f32 + 0.5;
        let (mut from, mut to) = (f32::INFINITY, f32::NEG_INFINITY);
        for (a, b) in [(p[0], p[1]), (p[1], p[2]), (p[2], p[0])] {
            // Always from top to bottom, so that a shared edge is the same for both triangles.
            let (a, b) = if (a.y, a.x) <= (b.y, b.x) { (a, b) } else { (b, a) };
            if a.y <= cy && cy < b.y {
                let x = a.x + (b.x - a.x) * ((cy - a.y) / (b.y - a.y));
                from = from.min(x);
                to = to.max(x);
            }
        }
        if from > to {
            continue;
        }
        let start = ((from - 0.5).ceil() as i32).max(clip.left);
        let end = ((to - 0.5).ceil() as i32).min(clip.right);
        if start >= end {
            continue;
        }
        let row = y as usize * width;
        let pixels = &mut buffer[row + start as usize..row + end as usize];
        let ry = cy - p[0].y;
        let rx = start as f32 + 0.5 - p[0].x;

        let tinted = |t: [u32; 4], c: [u32; 4]| [0, 1, 2, 3].map(|i| mul(t[i], c[i]));
        let shade = |x: f32| color.map(|(base, dx, dy)| (base + dx * x + dy * ry + 0.5).clamp(0.0, 255.0) as u32);
        if rows {
            let c = tinted(white, if flat_color { tint } else { shade(0.0) });
            if c[3] >= 255 {
                pixels.fill(c[0] << 16 | c[1] << 8 | c[2]);
            } else if c != [0; 4] {
                pixels.iter_mut().for_each(|pixel| blend(pixel, c));
            }
            continue;
        }
        if flat_texture {
            for (i, pixel) in pixels.iter_mut().enumerate() {
                blend(pixel, tinted(white, shade(rx + i as f32)));
            }
            continue;
        }
        let line = ((w.0 + w.2 * ry) * height_256 - 127.5).floor() as i32;
        for (i, pixel) in pixels.iter_mut().enumerate() {
            let x = rx + i as f32;
            let tx = ((u.0 + u.1 * x + u.2 * ry) * width_256 - 127.5).floor() as i32;
            let ty = if level { line } else { ((w.0 + w.1 * x + w.2 * ry) * height_256 - 127.5).floor() as i32 };
            let t = texture.sample(tx, ty);
            if t[3] == 0 {
                continue;
            }
            blend(pixel, if untinted { t } else { tinted(t, if flat_color { tint } else { shade(x) }) });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use egui::{pos2, vec2, ColorImage, FontId, Rounding, Shape, Stroke};

    const SIZE: (u32, u32) = (200, 120);

    struct Screen {
        ctx: egui::Context,
        renderer: Renderer,
        buffer: Vec<u32>,
        scale: f32,
    }

    impl Screen {
        fn new(scale: f32) -> Self {
            Self { ctx: egui::Context::default(), renderer: Renderer::default(), buffer: vec![0; (SIZE.0 * SIZE.1) as usize], scale }
        }

        fn show(&mut self, draw: impl Fn(&egui::Painter)) -> Vec<Area> {
            let size = vec2(SIZE.0 as f32, SIZE.1 as f32) / self.scale;
            let mut input = egui::RawInput { screen_rect: Some(Rect::from_min_size(Pos2::ZERO, size)), ..Default::default() };
            input.viewports.entry(input.viewport_id).or_default().native_pixels_per_point = Some(self.scale);
            let output = self.ctx.run(input, |ctx| draw(&ctx.layer_painter(egui::LayerId::background())));
            let shapes = self.ctx.tessellate(output.shapes, output.pixels_per_point);
            self.renderer.set_textures(&output.textures_delta);
            let areas = self.renderer.paint(&mut self.buffer, SIZE, output.pixels_per_point, Color32::BLACK, shapes);
            self.renderer.free_textures(&output.textures_delta);
            areas
        }

        fn at(&self, x: usize, y: usize) -> u32 {
            self.buffer[y * SIZE.0 as usize + x]
        }
    }

    fn scene(painter: &egui::Painter, x: f32) {
        painter.rect_filled(Rect::from_min_size(pos2(10.0, 10.0), vec2(80.0, 40.0)), 8.0, Color32::from_rgb(200, 30, 30));
        painter.circle_filled(pos2(x, 62.0), 6.5, Color32::from_white_alpha(128));
        painter.text(pos2(12.0, 14.0), egui::Align2::LEFT_TOP, "Song", FontId::proportional(16.0), Color32::WHITE);
        painter.add(Shape::line_segment([pos2(0.0, 70.0), pos2(150.0, 73.0)], Stroke::new(1.5_f32, Color32::GREEN)));
    }

    #[test]
    fn repainting_only_changes_gives_the_same_picture() {
        for scale in [1.0, 1.25, 1.5] {
            let mut partial = Screen::new(scale);
            partial.show(|p| scene(p, 20.0));
            partial.show(|p| scene(p, 20.0));
            let mut touched = 0;
            for x in 21..60 {
                touched = partial.show(|p| scene(p, x as f32)).iter().map(|a| a.size()).sum();
            }
            assert!(touched > 0 && touched < 2000, "{touched} pixels for a dot that moved");
            let mut whole = Screen::new(scale);
            whole.show(|p| scene(p, 59.0));
            assert!(partial.buffer == whole.buffer, "differs at scale {scale}");
        }
    }

    #[test]
    fn nothing_changed_means_nothing_painted() {
        let mut screen = Screen::new(1.0);
        screen.show(|p| scene(p, 20.0));
        screen.show(|p| scene(p, 20.0));
        assert!(screen.show(|p| scene(p, 20.0)).is_empty());
    }

    #[test]
    fn see_through_shapes_have_no_seams() {
        let mut screen = Screen::new(1.0);
        screen.show(|p| {
            p.rect_filled(Rect::from_min_size(pos2(20.0, 20.0), vec2(100.0, 60.0)), 12.0, Color32::from_rgba_premultiplied(100, 100, 100, 100));
        });
        let inside: HashSet<u32> = (34..106).flat_map(|x| (34..66).map(move |y| (x, y))).map(|(x, y)| screen.at(x, y)).collect();
        assert_eq!(inside, HashSet::from([0x64_64_64]));
        assert_eq!(screen.at(5, 5), 0);
    }

    #[test]
    fn pictures_keep_their_colours() {
        let mut screen = Screen::new(1.0);
        let mut image = ColorImage::new([40, 40], Color32::from_rgb(10, 20, 30));
        image.pixels[..800].fill(Color32::from_rgb(250, 120, 60));
        let texture = screen.ctx.load_texture("t", image, egui::TextureOptions::LINEAR);
        screen.show(|p| {
            let rect = Rect::from_min_size(pos2(10.0, 10.0), vec2(80.0, 80.0));
            p.add(egui::epaint::RectShape {
                rect,
                rounding: Rounding::same(8.0),
                fill: Color32::WHITE,
                stroke: Stroke::NONE,
                blur_width: 0.0,
                fill_texture_id: texture.id(),
                uv: Rect::from_min_max(pos2(0.0, 0.0), pos2(1.0, 1.0)),
            });
        });
        assert_eq!(screen.at(50, 25), 0xfa_78_3c);
        assert_eq!(screen.at(50, 75), 0x0a_14_1e);
    }

    /// `cargo test --release --offline -- --ignored paint_speed --nocapture`
    #[test]
    #[ignore = "measures time"]
    fn paint_speed() {
        const W: u32 = 1350;
        const H: u32 = 875;
        let ctx = egui::Context::default();
        let photo = |w: usize, h: usize| ColorImage::from_rgba_unmultiplied([w, h], &(0..w * h).flat_map(|i| [i as u8, (i / 7) as u8, (i / 31) as u8, 255]).collect::<Vec<_>>());
        let big = ctx.load_texture("big", photo(800, 450), egui::TextureOptions::LINEAR);
        let small = ctx.load_texture("small", photo(168, 95), egui::TextureOptions::LINEAR);
        let (mut renderer, mut buffer) = (Renderer::default(), vec![0; (W * H) as usize]);
        let mut times = [0.0; 2];
        for i in 0..80 {
            let mut input = egui::RawInput { screen_rect: Some(Rect::from_min_size(Pos2::ZERO, vec2(1080.0, 700.0))), ..Default::default() };
            input.viewports.entry(input.viewport_id).or_default().native_pixels_per_point = Some(1.25);
            let output = ctx.run(input, |ctx| {
                let p = ctx.layer_painter(egui::LayerId::background());
                crate::theme::glow(&p, Rect::from_min_size(Pos2::ZERO, vec2(1080.0, 500.0)), Color32::RED);
                crate::theme::picture(&p, Rect::from_min_size(pos2(24.0, 100.0), vec2(643.0, 361.0)), Some(&big), 12.0);
                p.rect_filled(Rect::from_min_size(pos2(692.0, 58.0), vec2(372.0, 625.0)), 16.0, crate::theme::PANEL);
                for row in 0..11 {
                    let at = pos2(700.0, 90.0 + row as f32 * 60.0 - (i * 7 % 60) as f32);
                    crate::theme::picture(&p, Rect::from_min_size(at, vec2(78.0, 44.0)), Some(&small), 6.0);
                    p.text(at + vec2(90.0, 2.0), egui::Align2::LEFT_TOP, "Big Buck Bunny 60fps 4K", FontId::proportional(14.5), Color32::WHITE);
                    p.text(at + vec2(90.0, 24.0), egui::Align2::LEFT_TOP, "Blender Foundation", FontId::proportional(12.5), Color32::GRAY);
                }
            });
            let shapes = ctx.tessellate(output.shapes, output.pixels_per_point);
            renderer.set_textures(&output.textures_delta);
            let whole = i % 2 == 0;
            if whole {
                renderer.size = (0, 0);
            }
            let start = std::time::Instant::now();
            renderer.paint(&mut buffer, (W, H), output.pixels_per_point, Color32::BLACK, shapes);
            times[usize::from(!whole)] += start.elapsed().as_secs_f64() * 1000.0 / 40.0;
        }
        println!("whole window {:.2} ms, scrolling the list {:.2} ms", times[0], times[1]);
    }
}
