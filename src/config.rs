const SUPABASE_URL: &str = "https://xkbjcrpqphzkkhcqqomc.supabase.co";
const SUPABASE_ANON_KEY: &str = "sb_publishable_fPiFlgkWv_C5H5r7Tegzsw_KbYOVw8z";
pub const YOUTUBE_API_KEY: &str = "AIzaSyDndQPUPQXob__vStk9iaRZnA6UrYjLVSs";
pub const DISCORD_APP_ID: &str = "1572898565502664734";

/// Development builds can be pointed at a local test server. Released builds always use the real one.
fn dev_override(name: &str) -> Option<&'static str> {
    if !cfg!(debug_assertions) {
        return None;
    }
    std::env::var(name).ok().filter(|v| !v.is_empty()).map(|v| &*v.leak())
}

pub fn supabase_url() -> &'static str {
    static URL: std::sync::OnceLock<&str> = std::sync::OnceLock::new();
    URL.get_or_init(|| dev_override("SYNCYTM_DEV_SUPABASE_URL").unwrap_or(SUPABASE_URL))
}

pub fn supabase_key() -> &'static str {
    SUPABASE_ANON_KEY
}

/// Test rooms shouldn't show up on anyone's Discord profile.
pub fn uses_test_server() -> bool {
    supabase_url() != SUPABASE_URL
}
