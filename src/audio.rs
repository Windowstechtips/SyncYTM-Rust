//! Audio output. ffmpeg decodes, a feeder thread queues the samples, and the sound card
//! callback plays them.
//!
//! Every block of samples carries the generation it was decoded for. A load or seek starts a
//! new generation, so audio from before it can never be heard or counted as progress.

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use std::io::Read;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::thread;
use std::time::{Duration, Instant};

const BLOCK_FRAMES: usize = 512;
const BUFFER_SECONDS: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayerState {
    /// No track loaded.
    Empty,
    /// Should be playing, but no audio has arrived yet.
    Buffering,
    Playing,
    Paused,
    /// The whole track has been heard.
    Ended,
    /// The audio could not be opened.
    Failed,
}

/// What the room engine needs from a player.
pub trait Player {
    fn load(&self, source: &str, start: f64, playing: bool);
    fn stop(&self);
    fn set_playing(&self, playing: bool);
    /// Move to `position` by reloading. Costs a moment of silence.
    fn seek(&self, position: f64);
    /// Move by `delta` seconds using only buffered audio (or a moment of silence to move back).
    /// Returns false when there isn't enough buffered.
    fn nudge(&self, delta: f64) -> bool;
    fn set_rate(&self, rate: f64);
    fn position(&self) -> f64;
    fn state(&self) -> PlayerState;
}

struct Block {
    generation: u64,
    samples: Vec<f32>,
}

#[derive(Default)]
struct Transport {
    generation: u64,
    source: Option<String>,
    playing: bool,
    /// Position of the first sample of this generation, plus what has been played since.
    base: f64,
    played: f64,
    /// Seconds of silence still to insert, and of audio still to skip.
    hold: f64,
    skip: f64,
    started: bool,
    decoded_all: bool,
    decoded_frames: u64,
    ended: bool,
    failed: bool,
}

struct Shared {
    transport: Mutex<Transport>,
    generation: AtomicU64,
    /// Frames queued for the current generation.
    buffered: AtomicU64,
    volume: AtomicU32,
    rate: AtomicU64,
    sample_rate: AtomicU32,
    channels: AtomicU32,
    device_lost: AtomicBool,
}

impl Shared {
    fn transport(&self) -> MutexGuard<'_, Transport> {
        self.transport.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Start a new generation from `position`. The feeder picks it up.
    fn restart(&self, t: &mut Transport, position: f64) {
        t.generation += 1;
        t.base = position.max(0.0);
        t.played = 0.0;
        t.hold = 0.0;
        t.skip = 0.0;
        t.started = false;
        t.decoded_all = false;
        t.decoded_frames = 0;
        t.ended = false;
        t.failed = false;
        self.buffered.store(0, Ordering::Release);
        self.rate.store(1.0_f64.to_bits(), Ordering::Relaxed);
        self.generation.store(t.generation, Ordering::Release);
    }
}

#[derive(Clone)]
pub struct AudioController {
    shared: Arc<Shared>,
}

impl AudioController {
    /// Starts the audio threads. Works without a sound card: one is picked up when it appears.
    pub fn new() -> Self {
        let shared = Arc::new(Shared {
            transport: Mutex::new(Transport::default()),
            generation: AtomicU64::new(0),
            buffered: AtomicU64::new(0),
            volume: AtomicU32::new(1.0_f32.to_bits()),
            rate: AtomicU64::new(1.0_f64.to_bits()),
            sample_rate: AtomicU32::new(0),
            channels: AtomicU32::new(0),
            device_lost: AtomicBool::new(false),
        });
        let for_output = shared.clone();
        thread::Builder::new()
            .name("audio-output".into())
            .spawn(move || run_output(for_output))
            .expect("could not start the audio thread");
        Self { shared }
    }

    pub fn set_volume(&self, volume: f32) {
        self.shared.volume.store(volume.clamp(0.0, 1.0).to_bits(), Ordering::Relaxed);
    }

    pub fn volume(&self) -> f32 {
        f32::from_bits(self.shared.volume.load(Ordering::Relaxed))
    }
}

impl Player for AudioController {
    fn load(&self, source: &str, start: f64, playing: bool) {
        let mut t = self.shared.transport();
        t.source = Some(source.to_string());
        t.playing = playing;
        self.shared.restart(&mut t, start);
    }

    fn stop(&self) {
        let mut t = self.shared.transport();
        t.source = None;
        t.playing = false;
        self.shared.restart(&mut t, 0.0);
    }

    fn set_playing(&self, playing: bool) {
        self.shared.transport().playing = playing;
    }

    fn seek(&self, position: f64) {
        let mut t = self.shared.transport();
        self.shared.restart(&mut t, position);
    }

    fn nudge(&self, delta: f64) -> bool {
        let mut t = self.shared.transport();
        if !t.started || t.ended {
            return false;
        }
        if delta <= 0.0 {
            if delta < -2.0 {
                return false;
            }
            t.hold = -delta;
            return true;
        }
        let rate = f64::from(self.shared.sample_rate.load(Ordering::Relaxed)).max(1.0);
        let available = self.shared.buffered.load(Ordering::Acquire) as f64 / rate;
        if delta + 0.15 > available {
            return false;
        }
        t.skip = delta;
        true
    }

    fn set_rate(&self, rate: f64) {
        self.shared.rate.store(rate.clamp(0.98, 1.02).to_bits(), Ordering::Relaxed);
    }

    fn position(&self) -> f64 {
        let t = self.shared.transport();
        t.base + t.played
    }

    fn state(&self) -> PlayerState {
        let t = self.shared.transport();
        if t.source.is_none() {
            PlayerState::Empty
        } else if t.failed {
            PlayerState::Failed
        } else if t.ended {
            PlayerState::Ended
        } else if !t.playing {
            PlayerState::Paused
        } else if t.started && self.shared.buffered.load(Ordering::Acquire) > 0 {
            PlayerState::Playing
        } else {
            PlayerState::Buffering
        }
    }
}

// ---- Output device ----

/// Keeps a stream open on the default device, following it when it changes or disappears.
fn run_output(shared: Arc<Shared>) {
    loop {
        shared.device_lost.store(false, Ordering::Release);
        match open_stream(&shared) {
            Ok((_stream, name)) => {
                // Continue the current track from where it was: the new device may want another format.
                {
                    let mut t = shared.transport();
                    if t.source.is_some() && !t.ended {
                        let position = t.base + t.played;
                        shared.restart(&mut t, position);
                    }
                }
                let mut last_check = Instant::now();
                while !shared.device_lost.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_millis(200));
                    if last_check.elapsed() > Duration::from_secs(2) {
                        last_check = Instant::now();
                        if default_device_name() != name {
                            break;
                        }
                    }
                }
                // Dropping the stream closes its sample channel, and ends its feeder.
            }
            Err(e) => {
                eprintln!("[Audio] {e}");
                thread::sleep(Duration::from_secs(2));
            }
        }
    }
}

fn default_device_name() -> Option<String> {
    cpal::default_host().default_output_device()?.name().ok()
}

fn open_stream(shared: &Arc<Shared>) -> Result<(cpal::Stream, Option<String>), String> {
    let device = cpal::default_host().default_output_device().ok_or("No audio output device")?;
    let name = device.name().ok();
    let config = device.default_output_config().map_err(|e| format!("No usable output format: {e}"))?;
    let sample_rate = config.sample_rate().0;
    let channels = usize::from(config.channels()).max(1);

    let blocks = (sample_rate as usize * BUFFER_SECONDS / BLOCK_FRAMES).max(8);
    let (tx, rx) = crossbeam_channel::bounded::<Block>(blocks);

    shared.sample_rate.store(sample_rate, Ordering::Relaxed);
    shared.channels.store(channels as u32, Ordering::Relaxed);

    let mut mixer = Mixer::new(shared.clone(), rx, sample_rate, channels);
    let stream_alive = Arc::downgrade(&mixer.alive);
    let for_feeder = shared.clone();
    let on_error = shared.clone();
    let stream = device
        .build_output_stream(
            &cpal::StreamConfig {
                channels: channels as u16,
                sample_rate: cpal::SampleRate(sample_rate),
                buffer_size: cpal::BufferSize::Default,
            },
            move |data: &mut [f32], _: &cpal::OutputCallbackInfo| mixer.fill(data),
            move |err| {
                eprintln!("[Audio] Stream error: {err}");
                on_error.device_lost.store(true, Ordering::Release);
            },
            None,
        )
        .map_err(|e| format!("Could not open the audio output: {e}"))?;
    stream.play().map_err(|e| format!("Could not start the audio output: {e}"))?;

    thread::Builder::new()
        .name("audio-feeder".into())
        .spawn(move || run_feeder(for_feeder, tx, stream_alive, sample_rate, channels))
        .map_err(|e| format!("Could not start the audio feeder: {e}"))?;
    Ok((stream, name))
}

/// Turns queued blocks into output. Runs on the sound card's callback.
struct Mixer {
    shared: Arc<Shared>,
    rx: crossbeam_channel::Receiver<Block>,
    /// Dropped with the stream, which tells the feeder to stop.
    alive: Arc<()>,
    sample_rate: f64,
    channels: usize,
    block: Option<Block>,
    /// Next frame to read in `block`.
    cursor: usize,
    generation: u64,
    /// The two frames we are between, and how far along we are.
    previous: Vec<f32>,
    current: Vec<f32>,
    phase: f64,
}

impl Mixer {
    fn new(shared: Arc<Shared>, rx: crossbeam_channel::Receiver<Block>, sample_rate: u32, channels: usize) -> Self {
        Self {
            shared,
            rx,
            alive: Arc::new(()),
            sample_rate: f64::from(sample_rate),
            channels,
            block: None,
            cursor: 0,
            generation: 0,
            previous: vec![0.0; channels],
            current: vec![0.0; channels],
            phase: 0.0,
        }
    }

    /// Read the next source frame into `current`. False when nothing is buffered.
    fn advance(&mut self) -> bool {
        loop {
            if let Some(block) = &self.block {
                let start = self.cursor * self.channels;
                if let Some(frame) = block.samples.get(start..start + self.channels) {
                    std::mem::swap(&mut self.previous, &mut self.current);
                    self.current.copy_from_slice(frame);
                    self.cursor += 1;
                    // The transport is locked, so nobody else changes the count meanwhile.
                    let left = self.shared.buffered.load(Ordering::Acquire).saturating_sub(1);
                    self.shared.buffered.store(left, Ordering::Release);
                    return true;
                }
            }
            match self.rx.try_recv() {
                Ok(block) if block.generation == self.generation => {
                    self.block = Some(block);
                    self.cursor = 0;
                }
                Ok(_) => {}
                Err(_) => {
                    self.block = None;
                    return false;
                }
            }
        }
    }

    fn fill(&mut self, data: &mut [f32]) {
        let shared = self.shared.clone();
        let mut t = shared.transport();
        if t.generation != self.generation {
            self.generation = t.generation;
            self.block = None;
            self.cursor = 0;
            self.phase = 0.0;
            self.previous.fill(0.0);
            self.current.fill(0.0);
        }
        data.fill(0.0);
        if t.source.is_none() {
            while self.rx.try_recv().is_ok() {}
            return;
        }
        // Blocks from before a seek would otherwise keep the feeder waiting while paused.
        if self.block.is_none() {
            while let Ok(block) = self.rx.try_recv() {
                if block.generation == self.generation {
                    self.block = Some(block);
                    self.cursor = 0;
                    break;
                }
            }
        }
        if !t.playing || t.ended {
            return;
        }

        let volume = f32::from_bits(shared.volume.load(Ordering::Relaxed));
        let rate = f64::from_bits(shared.rate.load(Ordering::Relaxed));
        let frame_time = 1.0 / self.sample_rate;

        while t.skip > 0.0 && self.advance() {
            t.skip -= frame_time;
            t.played += frame_time;
        }
        t.skip = 0.0;

        for out in data.chunks_mut(self.channels) {
            if t.hold > 0.0 {
                t.hold -= frame_time;
                continue;
            }
            self.phase += rate;
            let mut starved = false;
            while self.phase >= 1.0 {
                if !self.advance() {
                    starved = true;
                    break;
                }
                t.started = true;
                t.played += frame_time;
                self.phase -= 1.0;
            }
            if starved {
                self.phase = 0.0;
                if t.decoded_all {
                    t.ended = true;
                }
                return;
            }
            let mix = self.phase as f32;
            for (o, (a, b)) in out.iter_mut().zip(self.previous.iter().zip(&self.current)) {
                *o = (a + (b - a) * mix) * volume;
            }
        }
    }
}

// ---- Decoding ----

fn run_feeder(
    shared: Arc<Shared>,
    tx: crossbeam_channel::Sender<Block>,
    stream_alive: Weak<()>,
    sample_rate: u32,
    channels: usize,
) {
    let mut done = 0;
    while stream_alive.strong_count() > 0 {
        let (generation, source, position) = {
            let t = shared.transport();
            (t.generation, t.source.clone(), t.base)
        };
        if generation == done || source.is_none() {
            done = generation;
            thread::sleep(Duration::from_millis(5));
            continue;
        }
        done = generation;
        if let Err(e) = decode(&shared, &tx, generation, &source.unwrap_or_default(), position, sample_rate, channels) {
            eprintln!("[Audio] {e}");
        }
    }
}

fn decode(
    shared: &Shared,
    tx: &crossbeam_channel::Sender<Block>,
    generation: u64,
    source: &str,
    position: f64,
    sample_rate: u32,
    channels: usize,
) -> Result<(), String> {
    let is_current = || shared.generation.load(Ordering::Acquire) == generation;
    let finish = |frames: u64| {
        let mut t = shared.transport();
        if t.generation == generation {
            t.decoded_all = frames > 0;
            t.failed = frames == 0;
        }
    };

    let ffmpeg = crate::deps::find_ffmpeg().unwrap_or_else(|| "ffmpeg".into());
    let mut command = crate::deps::create_command(&ffmpeg);
    command.args(["-nostdin", "-loglevel", "error"]);
    if source.starts_with("https://") || source.starts_with("http://") {
        command.args(["-probesize", "65536", "-analyzeduration", "200000"]);
        command.args(["-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5"]);
    }
    command.args(["-ss", &format!("{position:.3}"), "-i", source, "-vn", "-f", "f32le"]);
    command.args(["-ac", &channels.to_string(), "-ar", &sample_rate.to_string(), "-"]);

    let mut child = match command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn() {
        Ok(child) => child,
        Err(e) => {
            finish(0);
            return Err(format!("Could not start ffmpeg: {e}"));
        }
    };
    let Some(mut stdout) = child.stdout.take() else {
        let _ = child.kill();
        finish(0);
        return Err("ffmpeg has no output".into());
    };

    let mut bytes = vec![0u8; BLOCK_FRAMES * channels * 4];
    let mut frames = 0u64;
    let mut reached_end = false;
    while is_current() {
        let filled = read_full(&mut stdout, &mut bytes);
        let samples = decode_f32le(&bytes[..filled], channels);
        reached_end = filled < bytes.len();
        let count = (samples.len() / channels) as u64;
        if count > 0 && !queue_block(shared, tx, Block { generation, samples }, count) {
            break;
        }
        frames += count;
        if reached_end {
            break;
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    if reached_end {
        finish(frames);
    }
    Ok(())
}

/// Waits for room in the buffer. False when the block is no longer wanted.
fn queue_block(shared: &Shared, tx: &crossbeam_channel::Sender<Block>, mut block: Block, frames: u64) -> bool {
    let generation = block.generation;
    loop {
        {
            // Counted first, and under the lock, so the callback never plays an uncounted block.
            let t = shared.transport();
            if t.generation != generation {
                return false;
            }
            shared.buffered.fetch_add(frames, Ordering::AcqRel);
            match tx.try_send(block) {
                Ok(()) => return true,
                Err(crossbeam_channel::TrySendError::Disconnected(_)) => return false,
                Err(crossbeam_channel::TrySendError::Full(b)) => {
                    shared.buffered.fetch_sub(frames, Ordering::AcqRel);
                    block = b;
                }
            }
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn read_full(reader: &mut impl Read, buffer: &mut [u8]) -> usize {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => break,
        }
    }
    filled
}

/// Whole frames only: a truncated last frame would swap the channels.
fn decode_f32le(bytes: &[u8], channels: usize) -> Vec<f32> {
    let whole = bytes.len() / (4 * channels) * (4 * channels);
    bytes[..whole].chunks_exact(4).map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]])).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const RATE: u32 = 1000;

    fn setup() -> (AudioController, crossbeam_channel::Sender<Block>, Mixer) {
        let shared = Arc::new(Shared {
            transport: Mutex::new(Transport::default()),
            generation: AtomicU64::new(0),
            buffered: AtomicU64::new(0),
            volume: AtomicU32::new(1.0_f32.to_bits()),
            rate: AtomicU64::new(1.0_f64.to_bits()),
            sample_rate: AtomicU32::new(RATE),
            channels: AtomicU32::new(1),
            device_lost: AtomicBool::new(false),
        });
        let (tx, rx) = crossbeam_channel::bounded(1000);
        let mixer = Mixer::new(shared.clone(), rx, RATE, 1);
        (AudioController { shared }, tx, mixer)
    }

    fn push(c: &AudioController, tx: &crossbeam_channel::Sender<Block>, frames: usize, value: f32) {
        let generation = c.shared.transport().generation;
        assert!(queue_block(&c.shared, tx, Block { generation, samples: vec![value; frames] }, frames as u64));
    }

    #[test]
    fn position_counts_only_what_was_heard() {
        let (c, tx, mut m) = setup();
        c.load("x", 5.0, true);
        assert_eq!(c.state(), PlayerState::Buffering);
        let mut out = vec![0.0; 100];
        m.fill(&mut out);
        assert_eq!(c.position(), 5.0);
        push(&c, &tx, 500, 0.5);
        m.fill(&mut out);
        assert!((c.position() - 5.1).abs() < 1e-6);
        assert_eq!(c.state(), PlayerState::Playing);
        assert_eq!(out[50], 0.5);
        c.set_playing(false);
        m.fill(&mut out);
        assert!((c.position() - 5.1).abs() < 1e-6);
        assert!(out.iter().all(|s| *s == 0.0));
    }

    #[test]
    fn audio_from_before_a_seek_is_never_heard() {
        let (c, tx, mut m) = setup();
        c.load("x", 0.0, true);
        push(&c, &tx, 500, 0.9);
        let mut out = vec![0.0; 100];
        m.fill(&mut out);
        c.seek(60.0);
        m.fill(&mut out);
        assert!(out.iter().all(|s| *s == 0.0));
        assert_eq!(c.position(), 60.0);
        push(&c, &tx, 200, 0.2);
        m.fill(&mut out);
        assert!(out.iter().all(|s| *s <= 0.2));
        assert!((c.position() - 60.1).abs() < 1e-6);
    }

    #[test]
    fn nudges_use_buffered_audio() {
        let (c, tx, mut m) = setup();
        c.load("x", 0.0, true);
        push(&c, &tx, 1000, 0.5);
        let mut out = vec![0.0; 100];
        m.fill(&mut out);
        assert!(c.nudge(0.3));
        m.fill(&mut out);
        assert!((c.position() - 0.5).abs() < 0.003);
        assert!(c.nudge(-0.1));
        m.fill(&mut out);
        assert!((c.position() - 0.5).abs() < 0.003);
        assert!(!c.nudge(0.45), "not enough left in the buffer");
    }

    #[test]
    fn rate_changes_how_fast_the_track_moves() {
        let (c, tx, mut m) = setup();
        c.load("x", 0.0, true);
        push(&c, &tx, 1100, 0.5);
        c.set_rate(1.01);
        m.fill(&mut vec![0.0; 1000]);
        assert!((c.position() - 1.01).abs() < 0.003, "{}", c.position());
    }

    #[test]
    fn ends_only_after_everything_was_played() {
        let (c, tx, mut m) = setup();
        c.load("x", 0.0, true);
        push(&c, &tx, 150, 0.5);
        c.shared.transport().decoded_all = true;
        let mut out = vec![0.0; 100];
        m.fill(&mut out);
        assert_eq!(c.state(), PlayerState::Playing);
        m.fill(&mut out);
        assert_eq!(c.state(), PlayerState::Ended);
    }

    #[test]
    fn a_cut_off_frame_does_not_swap_channels() {
        let mut bytes: Vec<u8> = [0.25_f32, -0.5, 1.0].iter().flat_map(|s| s.to_le_bytes()).collect();
        bytes.push(7);
        assert_eq!(decode_f32le(&bytes, 2), [0.25, -0.5]);
    }
}
