//! Сеанс Native API на диалог. Контракт и границы доверия — docs/realtime.md.
use std::io;
use std::time::Duration;

use pulsar_core::model::Model;
use pulsar_esphome::LiveInput;
use pulsar_media::LiveOutput;
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use super::{Controller, Phase, Tk};

const LIMIT: Duration = Duration::from_secs(300);

pub(super) struct Session {
    gain: watch::Sender<f32>,
    task: tokio::sync::oneshot::Receiver<bool>,
}

impl Session {
    pub(super) fn gain(&self, value: f32) {
        self.gain.send_replace(value);
    }
}

pub(super) async fn finished(session: &mut Option<Session>) -> bool {
    match session {
        Some(s) => (&mut s.task).await.unwrap_or(false),
        None => std::future::pending().await,
    }
}

pub(super) fn effective_word(ready: bool, word: &str) -> &str {
    if ready { word } else { "Off" }
}

impl Controller {
    pub(super) fn is_realtime_word(&self, phrase: &str) -> bool {
        let word = effective_word(self.api.live_ready(), &self.st.realtime_word);
        word != "Off" && word == phrase
    }

    pub(super) fn publish_realtime_word(&self) {
        self.api.publish_select(
            pulsar_esphome::SelectId::RealtimeWord,
            effective_word(self.api.live_ready(), &self.st.realtime_word),
        );
    }

    pub(super) fn stop_realtime(&mut self) {
        if self.live.is_some() {
            self.finish_interaction();
        }
    }

    pub(super) fn start_realtime(&mut self, preroll: Vec<i16>) {
        if !self.api.live_ready() {
            return;
        }
        self.cancel_arbitration();
        self.stop_thinking_sound();
        self.timers.cancel(Tk::FollowupWait);
        self.timers.cancel(Tk::Watchdog);
        self.clear_speech_display();
        self.dialog += 1;
        self.wake_dialog = false;
        self.phase = Phase::Listening;
        self.listen_started_ms = pulsar_core::now_ms();
        let rx = self.api.live_start(self.st.realtime_word.clone());
        for block in preroll.chunks(512) {
            self.api.live_audio(block.to_vec());
        }
        let (gain, level) = watch::channel(0.0);
        let model = self.model;
        let (mut done, task) = tokio::sync::oneshot::channel();
        pulsar_core::actors::spawn_actor("realtime", async move {
            tokio::select! {
                _ = done.closed() => {}
                result = timeout(LIMIT, run(model, rx, level)) => {
                    let _ = done.send(matches!(result, Ok(Ok(()))));
                }
            }
        });
        self.live = Some(Session { gain, task });
        self.mic.set_streaming(true);
        self.update_duck();
        self.apply_gains();
        self.update_ui();
    }
}

async fn run(
    model: &'static Model,
    mut rx: LiveInput,
    mut gain: watch::Receiver<f32>,
) -> io::Result<()> {
    let (out, mut events) = mpsc::channel(16);
    let mut speaker = LiveOutput::open(model, move |id, ok| {
        let _ = out.try_send((id, ok));
    })
    .ok_or(io::ErrorKind::NotConnected)?;
    speaker.gain(*gain.borrow_and_update());
    let mut sink: Option<UnixStream> = None;
    let mut item = 0;
    let mut pending = false;
    let mut generation = 0;
    loop {
        tokio::select! {
            biased;
            changed = rx.interrupt.changed() => {
                changed.map_err(|_| io::ErrorKind::BrokenPipe)?;
                generation = *rx.interrupt.borrow_and_update();
                sink = None;
                pending = false;
                speaker.interrupt();
            }
            event = events.recv() => match event {
                Some((id, _)) if id != item || !pending => {}
                Some((_, true)) => pending = false,
                _ => return Err(io::ErrorKind::BrokenPipe.into()),
            },
            changed = gain.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                speaker.gain(*gain.borrow_and_update());
            }
            packet = rx.audio.recv() => {
                let (epoch, packet) = packet.ok_or(io::ErrorKind::BrokenPipe)?;
                if epoch != generation {
                    continue;
                }
                match packet.as_slice() {
                    [1] => {
                        sink = None;
                        speaker.end();
                    }
                    [2] => {
                        if pending {
                            drop(sink.take());
                            speaker.end();
                            return timeout(Duration::from_secs(5), async {
                                loop {
                                    tokio::select! {
                                        biased;
                                        _ = rx.interrupt.changed() => {
                                            return Err(io::ErrorKind::BrokenPipe.into());
                                        }
                                        changed = gain.changed() => {
                                            changed.map_err(|_| io::ErrorKind::BrokenPipe)?;
                                            speaker.gain(*gain.borrow_and_update());
                                        }
                                        event = events.recv() => match event {
                                            Some((id, _)) if id != item => {}
                                            Some((_, true)) => return Ok(()),
                                            _ => return Err(io::ErrorKind::BrokenPipe.into()),
                                        }
                                    }
                                }
                            }).await?;
                        }
                        return Ok(());
                    }
                    audio if audio.len().is_multiple_of(4) => {
                        if sink.is_none() {
                            item += 1;
                            pending = true;
                            let fd = speaker.start(item).ok_or(io::ErrorKind::BrokenPipe)?;
                            sink = Some(UnixStream::from_std(fd)?);
                        }
                        if let Some(stream) = &mut sink {
                            tokio::select! {
                                biased;
                                changed = rx.interrupt.changed() => {
                                    changed.map_err(|_| io::ErrorKind::BrokenPipe)?;
                                    generation = *rx.interrupt.borrow_and_update();
                                    sink = None;
                                    pending = false;
                                    speaker.interrupt();
                                }
                                result = timeout(Duration::from_secs(1), stream.write_all(audio)) => {
                                    result??;
                                }
                            }
                        }
                    }
                    _ => return Err(io::ErrorKind::InvalidData.into()),
                }
            },
        }
    }
}

#[test]
fn realtime_requires_companion() {
    assert_eq!(effective_word(false, "Алиса"), "Off");
    assert_eq!(effective_word(true, "Алиса"), "Алиса");
    assert_eq!(effective_word(true, "Off"), "Off");
}
