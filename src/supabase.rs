//! Accounts and saved rooms.

use crate::config::{supabase_key, supabase_url};
use crate::models::{Room, UserSession};
use crate::util::now_secs;
use reqwest::{Method, RequestBuilder, StatusCode};
use serde_json::{json, Map, Value};
use std::path::PathBuf;
use tokio::sync::Mutex;

// Leaves out queues (large) and passwords (nobody else's business).
const LIST_COLUMNS: &str = "id,name,host_id,is_private,current_video";

#[derive(Debug, Clone, PartialEq)]
pub enum ApiError {
    /// The session is no longer valid: sign in again.
    SignedOut,
    Other(String),
}

impl From<reqwest::Error> for ApiError {
    fn from(e: reqwest::Error) -> Self {
        eprintln!("[Supabase] {}", e.without_url());
        Self::Other("Couldn’t reach SyncYTM. Check your internet connection.".into())
    }
}

pub struct SupabaseService {
    client: reqwest::Client,
    session: Mutex<Option<UserSession>>,
}

impl SupabaseService {
    pub fn new(session: Option<UserSession>) -> Self {
        let client = crate::util::http();
        Self { client, session: Mutex::new(session) }
    }

    // ---- Account ----

    async fn auth(&self, path: &str, body: Value) -> Result<Value, ApiError> {
        let response = self
            .client
            .post(format!("{}/auth/v1/{path}", supabase_url()))
            .header("apikey", supabase_key())
            .json(&body)
            .send()
            .await?;
        let status = response.status();
        let body: Value = response.json().await?;
        if status.is_success() {
            return Ok(body);
        }
        // Server trouble says nothing about whether the login is still good.
        if status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS && path.contains("refresh_token") {
            return Err(ApiError::SignedOut);
        }
        let text = ["error_description", "msg", "message"].iter().find_map(|k| body[*k].as_str());
        Err(ApiError::Other(text.unwrap_or("Something went wrong. Try again.").to_string()))
    }

    async fn keep(&self, slot: &mut Option<UserSession>, body: &Value) -> Result<UserSession, ApiError> {
        let session = parse_session(body).ok_or_else(|| ApiError::Other("SyncYTM sent an unexpected reply. Try again.".into()))?;
        save_session(&session);
        *slot = Some(session.clone());
        Ok(session)
    }

    pub async fn login(&self, email: &str, password: &str) -> Result<UserSession, ApiError> {
        let body = self.auth("token?grant_type=password", json!({ "email": email, "password": password })).await?;
        let mut slot = self.session.lock().await;
        self.keep(&mut slot, &body).await
    }

    /// `None` means the account exists but its email address must be confirmed first.
    pub async fn signup(&self, email: &str, password: &str, username: &str) -> Result<Option<UserSession>, ApiError> {
        let body = self.auth("signup", json!({ "email": email, "password": password, "data": { "username": username } })).await?;
        if !body["access_token"].is_string() {
            return Ok(None);
        }
        let mut slot = self.session.lock().await;
        self.keep(&mut slot, &body).await.map(Some)
    }

    pub async fn sign_out(&self) {
        *self.session.lock().await = None;
        let _ = std::fs::remove_file(session_file_path());
    }

    /// A token that still works. Renewals are done one at a time, as each refresh token works once.
    async fn token(&self, rejected: Option<&str>) -> Result<String, ApiError> {
        let mut slot = self.session.lock().await;
        let Some(session) = slot.clone() else { return Err(ApiError::SignedOut) };
        let expiring = session.expires_at.is_some_and(|t| t < now_secs() + 60);
        if !expiring && rejected != Some(session.access_token.as_str()) {
            return Ok(session.access_token);
        }
        let Some(refresh) = &session.refresh_token else { return Err(ApiError::SignedOut) };
        let body = self.auth("token?grant_type=refresh_token", json!({ "refresh_token": refresh })).await?;
        Ok(self.keep(&mut slot, &body).await?.access_token)
    }

    // ---- Rooms ----

    async fn rooms(&self, method: Method, query: &str, body: Option<Value>) -> Result<Vec<Room>, ApiError> {
        let build = |token: &str| -> RequestBuilder {
            let request = self
                .client
                .request(method.clone(), format!("{}/rest/v1/rooms{query}", supabase_url()))
                .header("apikey", supabase_key())
                .header("Prefer", if method == Method::PATCH { "return=minimal" } else { "return=representation" })
                .bearer_auth(token);
            match &body {
                Some(body) => request.json(body),
                None => request,
            }
        };
        let token = self.token(None).await?;
        let mut response = build(&token).send().await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            let token = self.token(Some(&token)).await?;
            response = build(&token).send().await?;
        }
        let status = response.status();
        if !status.is_success() {
            eprintln!("[Supabase] rooms: {status}");
            return Err(match status {
                StatusCode::UNAUTHORIZED => ApiError::SignedOut,
                _ => ApiError::Other(format!("SyncYTM couldn’t do that right now (error {}).", status.as_u16())),
            });
        }
        if method == Method::PATCH {
            return Ok(Vec::new());
        }
        Ok(response.json().await?)
    }

    pub async fn list_rooms(&self) -> Result<Vec<Room>, ApiError> {
        self.rooms(Method::GET, &format!("?select={LIST_COLUMNS}&order=created_at.desc"), None).await
    }

    pub async fn get_room(&self, room_id: &str) -> Result<Room, ApiError> {
        let query = format!("?id=eq.{}&select=*&limit=1", urlencoding::encode(room_id));
        self.rooms(Method::GET, &query, None)
            .await?
            .pop()
            .ok_or_else(|| ApiError::Other("That room doesn’t exist any more.".into()))
    }

    pub async fn create_room(&self, host_id: &str, name: &str, password: Option<&str>) -> Result<Room, ApiError> {
        let body = json!({ "host_id": host_id, "name": name, "is_private": password.is_some(), "password_hash": password });
        self.rooms(Method::POST, "", Some(body))
            .await?
            .pop()
            .ok_or_else(|| ApiError::Other("The room was created, but couldn’t be opened. Refresh the list.".into()))
    }

    pub async fn update_room(&self, room_id: &str, patch: &Map<String, Value>) -> Result<(), ApiError> {
        let query = format!("?id=eq.{}", urlencoding::encode(room_id));
        self.rooms(Method::PATCH, &query, Some(json!(patch))).await.map(|_| ())
    }
}

fn parse_session(body: &Value) -> Option<UserSession> {
    let user = &body["user"];
    let id = user["id"].as_str().filter(|s| !s.is_empty())?.to_string();
    let email = user["email"].as_str().filter(|s| !s.is_empty()).unwrap_or(&id).to_string();
    let username = user["user_metadata"]["username"].as_str().filter(|s| !s.trim().is_empty());
    Some(UserSession {
        username: username.unwrap_or_else(|| email.split('@').next().unwrap_or("Guest")).to_string(),
        access_token: body["access_token"].as_str().filter(|s| !s.is_empty())?.to_string(),
        refresh_token: body["refresh_token"].as_str().map(str::to_string),
        expires_at: body["expires_in"].as_u64().map(|s| now_secs() + s),
        id,
        email,
    })
}

/// The room in an invite link, or a bare room id.
pub fn room_id_from(text: &str) -> Option<String> {
    let text = text.trim();
    let id = text.split_once("/room/").map_or(text, |(_, rest)| rest);
    let id = id.split(['/', '?', '#']).next()?.to_ascii_lowercase();
    let is_uuid = id.len() == 36
        && id.char_indices().all(|(i, c)| if [8, 13, 18, 23].contains(&i) { c == '-' } else { c.is_ascii_hexdigit() });
    is_uuid.then_some(id)
}

// ---- Staying signed in ----

fn session_file_path() -> PathBuf {
    crate::settings::app_root_dir().join("session.json")
}

fn save_session(session: &UserSession) {
    if let Ok(data) = serde_json::to_string_pretty(session) {
        if let Err(e) = crate::settings::write_file(&session_file_path(), data.as_bytes()) {
            eprintln!("[Auth] Could not save the session: {e}");
        }
    }
}

pub fn load_saved_session() -> Option<UserSession> {
    serde_json::from_str(&std::fs::read_to_string(session_file_path()).ok()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_invite_links() {
        let id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
        for text in [
            id.to_string(),
            format!("https://syncytm.netlify.app/room/{id}"),
            format!("  https://syncytm.netlify.app/room/{id}/?ref=chat#top "),
        ] {
            assert_eq!(room_id_from(&text).as_deref(), Some(id));
        }
        assert_eq!(room_id_from("hello"), None);
        assert_eq!(room_id_from("https://syncytm.netlify.app/"), None);
    }

    #[test]
    fn needs_an_id_and_a_token_to_be_signed_in() {
        assert!(parse_session(&json!({ "access_token": "t", "user": {} })).is_none());
        let s = parse_session(&json!({ "access_token": "t", "expires_in": 3600, "user": { "id": "u", "email": "amaya@x.test" } })).unwrap();
        assert_eq!(s.username, "amaya");
        assert!(s.expires_at.unwrap() > now_secs());
    }
}
