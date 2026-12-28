use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Milliseconds since 1970. Steady: it doesn't jump when Windows corrects its clock.
pub fn now_ms() -> f64 {
    static START: OnceLock<(Instant, f64)> = OnceLock::new();
    let (start, wall) = START.get_or_init(|| {
        (Instant::now(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64() * 1000.0)
    });
    wall + start.elapsed().as_secs_f64() * 1000.0
}

pub fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// One client for everything: each has its own connections and certificates in memory.
pub fn http() -> reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(20))
                .pool_max_idle_per_host(1)
                .pool_idle_timeout(std::time::Duration::from_secs(30))
                .build()
                .unwrap_or_default()
        })
        .clone()
}

/// A file's contents without reading it into memory: Windows fetches only the parts that are
/// used, and can share them with other programs. Stays open until the app closes.
#[cfg(windows)]
pub fn map_file(path: &std::path::Path) -> Option<&'static [u8]> {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;
    #[link(name = "kernel32")]
    extern "system" {
        fn CreateFileMappingW(file: *mut c_void, security: *const c_void, protect: u32, high: u32, low: u32, name: *const u16) -> *mut c_void;
        fn MapViewOfFile(mapping: *mut c_void, access: u32, high: u32, low: u32, bytes: usize) -> *mut c_void;
        fn CloseHandle(handle: *mut c_void) -> i32;
    }
    const PAGE_READONLY: u32 = 2;
    const FILE_MAP_READ: u32 = 4;
    let file = std::fs::File::open(path).ok()?;
    let size = usize::try_from(file.metadata().ok()?.len()).ok().filter(|s| *s > 0)?;
    // SAFETY: the view covers `size` bytes, is read-only and is never unmapped. It keeps the
    // mapping alive after both handles are closed, and Windows refuses to shorten a mapped file.
    unsafe {
        let mapping = CreateFileMappingW(file.as_raw_handle().cast(), std::ptr::null(), PAGE_READONLY, 0, 0, std::ptr::null());
        if mapping.is_null() {
            return None;
        }
        let view = MapViewOfFile(mapping, FILE_MAP_READ, 0, 0, 0);
        CloseHandle(mapping);
        (!view.is_null()).then(|| std::slice::from_raw_parts(view.cast::<u8>(), size))
    }
}

#[cfg(not(windows))]
pub fn map_file(_: &std::path::Path) -> Option<&'static [u8]> {
    None
}

/// `3:07`, or `1:02:03` from an hour on.
pub fn format_duration(seconds: f64) -> String {
    let total = if seconds.is_finite() { seconds.max(0.0) as u64 } else { 0 };
    let (h, m, s) = (total / 3600, total / 60 % 60, total % 60);
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

/// Unix seconds to `2026-01-31T12:00:00Z`, as the database expects.
pub fn to_iso(secs: u64) -> String {
    // Civil-from-days, by Howard Hinnant.
    let z = (secs / 86_400) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let t = secs % 86_400;
    format!("{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z", t / 3600, t / 60 % 60, t % 60)
}

/// Reads the UTC timestamps Postgres returns (`2026-01-31T12:00:00.123+00:00`).
pub fn from_iso(text: &str) -> Option<f64> {
    let part = |range: std::ops::Range<usize>| text.get(range)?.parse::<i64>().ok();
    let (y, m, d) = (part(0..4)?, part(5..7)?, part(8..10)?);
    let (h, min, s) = (part(11..13)?, part(14..16)?, part(17..19)?);
    if !(1..=12).contains(&m) {
        return None;
    }
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some((days * 86_400 + h * 3600 + min * 60 + s) as f64)
}

/// The time on the user's clock, like `14:05`.
pub fn local_time() -> String {
    #[cfg(windows)]
    {
        #[repr(C)]
        #[derive(Default)]
        struct SystemTimeParts {
            year: u16,
            month: u16,
            day_of_week: u16,
            day: u16,
            hour: u16,
            minute: u16,
            second: u16,
            milliseconds: u16,
        }
        #[link(name = "kernel32")]
        extern "system" {
            fn GetLocalTime(out: *mut SystemTimeParts);
        }
        let mut t = SystemTimeParts::default();
        // SAFETY: `t` matches the layout of SYSTEMTIME and outlives the call.
        unsafe { GetLocalTime(&mut t) };
        format!("{:02}:{:02}", t.hour, t.minute)
    }
    #[cfg(not(windows))]
    {
        let s = now_secs();
        format!("{:02}:{:02}", s / 3600 % 24, s / 60 % 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_round_trip() {
        assert_eq!(to_iso(0), "1970-01-01T00:00:00Z");
        assert_eq!(to_iso(1_798_442_421), "2026-12-28T07:20:21Z");
        for t in [0u64, 951_782_400, 1_709_164_800, 1_798_442_421] {
            assert_eq!(from_iso(&to_iso(t)), Some(t as f64));
        }
        assert_eq!(from_iso("2026-12-28T07:20:21.55+00:00"), Some(1_798_442_421.0));
        assert_eq!(from_iso("nonsense"), None);
    }

    #[test]
    fn durations() {
        assert_eq!(format_duration(187.9), "3:07");
        assert_eq!(format_duration(3723.0), "1:02:03");
        assert_eq!(format_duration(f64::NAN), "0:00");
    }
}
