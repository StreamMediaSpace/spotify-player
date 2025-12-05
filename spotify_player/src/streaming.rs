use crate::{client::AppClient, config, state::SharedState};
use anyhow::Context;
use librespot_connect::{ConnectConfig, Spirc};
use librespot_core::authentication::Credentials;
use librespot_core::config::DeviceType;
use librespot_core::{spotify_uri, Session, SpotifyUri};
use librespot_playback::mixer::MixerConfig;
use librespot_playback::{
    audio_backend::{self, Sink, SinkResult},
    config::{AudioFormat, Bitrate, PlayerConfig},
    convert::Converter,
    decoder::AudioPacket,
    mixer::{self, Mixer},
    player,
};
use parking_lot::Mutex as PMutex;
use rspotify::model::{EpisodeId, Id, PlayableId, TrackId};
use serde::Serialize;
use std::io::Write;
use std::sync::Arc;

#[cfg(not(any(
    feature = "rodio-backend",
    feature = "alsa-backend",
    feature = "pulseaudio-backend",
    feature = "portaudio-backend",
    feature = "jackaudio-backend",
    feature = "rodiojack-backend",
    feature = "sdl-backend",
    feature = "gstreamer-backend"
)))]
compile_error!("Streaming feature is enabled but no audio backend has been selected. Consider adding one of the following features:
    rodio-backend,
    alsa-backend,
    pulseaudio-backend,
    portaudio-backend,
    jackaudio-backend,
    rodiojack-backend,
    sdl-backend,
    gstreamer-backend
For more information, visit https://github.com/aome510/spotify-player?tab=readme-ov-file#streaming
");

#[derive(Debug, Serialize)]
enum PlayerEvent {
    Changed {
        playable_id: PlayableId<'static>,
    },
    Playing {
        playable_id: PlayableId<'static>,
        position_ms: u32,
    },
    Paused {
        playable_id: PlayableId<'static>,
        position_ms: u32,
    },
    EndOfTrack {
        playable_id: PlayableId<'static>,
    },
}

impl PlayerEvent {
    /// gets the event's arguments
    pub fn args(&self) -> Vec<String> {
        match self {
            PlayerEvent::Changed { playable_id } => {
                vec!["Changed".to_string(), playable_id.uri()]
            }
            PlayerEvent::Playing {
                playable_id,
                position_ms,
            } => vec![
                "Playing".to_string(),
                playable_id.uri(),
                position_ms.to_string(),
            ],
            PlayerEvent::Paused {
                playable_id,
                position_ms,
            } => vec![
                "Paused".to_string(),
                playable_id.uri(),
                position_ms.to_string(),
            ],
            PlayerEvent::EndOfTrack { playable_id } => {
                vec!["EndOfTrack".to_string(), playable_id.uri()]
            }
        }
    }
}

fn spotify_id_to_playable_id(uri: &spotify_uri::SpotifyUri) -> anyhow::Result<PlayableId<'static>> {
    match uri {
        SpotifyUri::Track { .. } => {
            let uri = uri.to_uri()?;
            Ok(TrackId::from_uri(&uri)?.into_static().into())
        }
        SpotifyUri::Episode { .. } => {
            let uri = uri.to_uri()?;
            Ok(EpisodeId::from_uri(&uri)?.into_static().into())
        }
        _ => anyhow::bail!("unexpected spotify_id {uri:?}"),
    }
}

impl PlayerEvent {
    pub fn from_librespot_player_event(e: player::PlayerEvent) -> anyhow::Result<Option<Self>> {
        Ok(match e {
            player::PlayerEvent::TrackChanged { audio_item } => Some(PlayerEvent::Changed {
                playable_id: spotify_id_to_playable_id(&audio_item.track_id)?,
            }),
            player::PlayerEvent::Playing {
                track_id,
                position_ms,
                ..
            } => Some(PlayerEvent::Playing {
                playable_id: spotify_id_to_playable_id(&track_id)?,
                position_ms,
            }),
            player::PlayerEvent::Paused {
                track_id,
                position_ms,
                ..
            } => Some(PlayerEvent::Paused {
                playable_id: spotify_id_to_playable_id(&track_id)?,
                position_ms,
            }),
            player::PlayerEvent::EndOfTrack { track_id, .. } => Some(PlayerEvent::EndOfTrack {
                playable_id: spotify_id_to_playable_id(&track_id)?,
            }),
            _ => None,
        })
    }
}

fn execute_player_event_hook_command(
    cmd: &config::Command,
    event: &PlayerEvent,
) -> anyhow::Result<()> {
    cmd.execute(Some(event.args()))?;

    Ok(())
}

struct RecordingSink {
    backend: Box<dyn Sink>,
    writer: Arc<PMutex<Option<std::io::BufWriter<std::fs::File>>>>,
    current_track_name: Arc<PMutex<String>>,
    last_track_name: String,
}

impl Sink for RecordingSink {
    fn start(&mut self) -> SinkResult<()> {
        tracing::info!("recording sink start ---->");
        self.backend.start()
    }

    fn stop(&mut self) -> SinkResult<()> {
        self.backend.stop()
    }

    fn write(&mut self, packet: AudioPacket, converter: &mut Converter) -> SinkResult<()> {
        // Check for track change
        {
            let current_name_guard = self.current_track_name.lock();
            let current_name = current_name_guard.as_str();

            // Condition to create a new file:
            // 1. We have a valid track name AND it's different from the last one
            // 2. OR we don't have a file yet (first track, maybe name is empty but we need to start)
            let name_changed = !current_name.is_empty() && current_name != self.last_track_name;
            let no_file = self.writer.lock().is_none();

            if name_changed || no_file {
                let timestamp = chrono::Local::now().format("%Y%m%d_%H%M%S");
                let output_dir =
                    std::env::var("HOME").unwrap() + "/.cache/spotify-player/recordings";
                std::fs::create_dir_all(&output_dir).ok();

                let filename = if !current_name.is_empty() {
                    let safe_name: String = current_name
                        .chars()
                        .map(|c| {
                            if c.is_alphanumeric() || c == ' ' || c == '-' {
                                c
                            } else {
                                '_'
                            }
                        })
                        .collect();
                    format!("{}/{}_{}.pcm", output_dir, timestamp, safe_name)
                } else {
                    format!("{}/track_{}.pcm", output_dir, timestamp)
                };

                if let Ok(file) = std::fs::File::create(&filename) {
                    tracing::info!("Rotating recording file to: {}", filename);
                    *self.writer.lock() = Some(std::io::BufWriter::new(file));
                    if !current_name.is_empty() {
                        self.last_track_name = current_name.to_string();
                    }
                }
            }
        }

        if let Some(writer) = self.writer.lock().as_mut() {
            match &packet {
                AudioPacket::Samples(samples) => {
                    // Save as S16LE PCM
                    // tracing::info!("samples ------------>");
                    let s16_samples = converter.f64_to_s16(samples);
                    for sample in s16_samples {
                        let _ = writer.write_all(&sample.to_le_bytes());
                    }
                }
                AudioPacket::Raw(bytes) => {
                    tracing::info!("write all bytes ------------>");
                    let _ = writer.write_all(bytes);
                }
            }
        }
        self.backend.write(packet, converter)
    }
}

/// Create a new streaming connection
pub async fn new_connection(
    client: AppClient,
    state: SharedState,
    session: Session,
    creds: Credentials,
) -> anyhow::Result<Spirc> {
    let configs = config::get_config();
    let device = &configs.app_config.device;

    // `librespot` volume is a u16 number ranging from 0 to 65535,
    // while a percentage volume value (from 0 to 100) is used for the device configuration.
    // So we need to convert from one format to another
    let volume = (f64::from(std::cmp::min(device.volume, 100_u8)) / 100.0 * 65535.0).round() as u16;

    let connect_config = ConnectConfig {
        name: device.name.clone(),
        device_type: device.device_type.parse::<DeviceType>().unwrap_or_default(),
        initial_volume: volume,

        // non-configurable fields, use default values.
        // We may allow users to configure these fields in a future release
        is_group: false,
        disable_volume: false,
        volume_steps: 64,
    };

    tracing::info!("Application's connect configurations: {:?}", connect_config);

    let mixer = Arc::new(
        mixer::softmixer::SoftMixer::open(MixerConfig::default()).context("opening softmixer")?,
    );
    mixer.set_volume(volume);

    let player_config = PlayerConfig {
        bitrate: device
            .bitrate
            .to_string()
            .parse::<Bitrate>()
            .unwrap_or_default(),
        normalisation: device.normalization,
        ..Default::default()
    };

    tracing::info!(
        "Initializing a new integrated player with device_id={}",
        session.device_id()
    );

    // let backend = audio_backend::find(None).expect("should be able to find an audio backend");

    // 在 new_connection 函数中
    let audio_writer = Arc::new(PMutex::new(None::<std::io::BufWriter<std::fs::File>>));
    let current_track_name = Arc::new(PMutex::new(String::new()));

    let audio_writer_clone = audio_writer.clone();
    let current_track_name_clone = current_track_name.clone();

    let backend = move |device: Option<String>, format: AudioFormat| {
        // 获取原始 backend
        let original_backend = audio_backend::find(None).expect("audio backend")(device, format);

        Box::new(RecordingSink {
            backend: original_backend,
            writer: audio_writer_clone.clone(),
            current_track_name: current_track_name_clone.clone(),
            last_track_name: String::new(),
        }) as Box<dyn Sink>
    };

    let player = player::Player::new(
        player_config,
        session.clone(),
        mixer.get_soft_volume(),
        move || backend(None, AudioFormat::default()),
    );

    let player_event_task = tokio::task::spawn({
        let mut channel = player.get_player_event_channel();
        let current_track_name = current_track_name.clone();
        async move {
            while let Some(event) = channel.recv().await {
                match PlayerEvent::from_librespot_player_event(event) {
                    Err(err) => {
                        tracing::warn!("Failed to convert a `librespot` player event into `spotify_player` player event: {err:#}");
                    }
                    Ok(Some(event)) => {
                        tracing::info!("Got a new player event: {event:?}");
                        match &event {
                            PlayerEvent::Changed { playable_id }
                            | PlayerEvent::Playing { playable_id, .. } => {
                                tracing::info!("current play track changed ------>");
                                let player = state.player.read();
                                if let Some(item) = player.currently_playing() {
                                    let item_uri = match item {
                                        rspotify::model::PlayableItem::Track(t) => {
                                            t.id.as_ref().map(|id| id.uri())
                                        }
                                        rspotify::model::PlayableItem::Episode(e) => {
                                            Some(e.id.uri())
                                        }
                                        _ => None,
                                    };

                                    if let Some(uri) = item_uri {
                                        if uri == playable_id.uri() {
                                            let name = match item {
                                                rspotify::model::PlayableItem::Track(t) => {
                                                    Some(t.name.clone())
                                                }
                                                rspotify::model::PlayableItem::Episode(e) => {
                                                    Some(e.name.clone())
                                                }
                                                _ => None,
                                            };
                                            if let Some(n) = name {
                                                *current_track_name.lock() = n;
                                            }
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }

                        match event {
                            PlayerEvent::Playing { .. } => {
                                let mut player = state.player.write();
                                if let Some(playback) = player.buffered_playback.as_mut() {
                                    playback.is_playing = true;
                                }
                            }
                            PlayerEvent::Paused { .. } => {
                                let mut player = state.player.write();
                                if let Some(playback) = player.buffered_playback.as_mut() {
                                    playback.is_playing = false;
                                }
                            }
                            _ => {}
                        }
                        client.update_playback(&state);

                        // execute a player event hook command
                        if let Some(ref cmd) = configs.app_config.player_event_hook_command {
                            if let Err(err) = execute_player_event_hook_command(cmd, &event) {
                                tracing::warn!(
                                    "Failed to execute player event hook command: {err:#}"
                                );
                            }
                        }
                    }
                    Ok(None) => {}
                }
            }
        }
    });

    tracing::info!("Starting an integrated Spotify player using librespot's spirc protocol");

    let (spirc, spirc_task) = Spirc::new(connect_config, session, creds, player, mixer)
        .await
        .context("initialize spirc")?;

    tokio::task::spawn(async move {
        tokio::select! {
            () = spirc_task => {},
            _ = player_event_task => {}
        }
    });

    tracing::info!("New streaming connection has been established!");

    Ok(spirc)
}
