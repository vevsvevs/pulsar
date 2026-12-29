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
const DRAIN_LIMIT: Duration = Duration::from_secs(5);

pub(super) enum End {
    Completed,
    Timeout,
    Failed,
}

pub(super) struct Session {
    gain: watch::Sender<f32>,
    task: tokio::sync::oneshot::Receiver<End>,
}

impl Session {
    pub(super) fn gain(&self, value: f32) {
        self.gain.send_replace(value);
    }
}

pub(super) async fn finished(session: &mut Option<Session>) -> End {
    match session {
        Some(s) => (&mut s.task).await.unwrap_or(End::Failed),
        None => std::future::pending().await,
    }
}

impl Controller {
    pub(super) fn stop_realtime(&mut self) {
        if self.live.is_some() {
            self.finish_interaction();
        }
    }

    pub(super) fn start_realtime(&mut self, wake_phrase: String) {
        self.cancel_arbitration();
        self.stop_thinking_sound();
        self.timers.cancel(Tk::FollowupWait);
        self.timers.cancel(Tk::Watchdog);
        self.clear_speech_display();
        self.dialog += 1;
        self.wake_dialog = false;
        self.phase = Phase::Listening;
        self.listen_started_ms = pulsar_core::now_ms();
        // Начинаем новый поток после STT-команды, без её пре-ролла.
        // Смена поколения сбрасывает оставшиеся в очереди аудио и команды старого Assist.
        self.mic.set_streaming(false);
        self.mic.set_detection(false);
        self.update_detection();
        let rx = self.api.live_start(wake_phrase);
        let (gain, level) = watch::channel(0.0);
        let model = self.model;
        let (mut done, task) = tokio::sync::oneshot::channel();
        pulsar_core::actors::spawn_actor("realtime", async move {
            tokio::select! {
                _ = done.closed() => {}
                result = timeout(LIMIT, run(model, rx, level)) => {
                    let _ = done.send(match result {
                        Ok(Ok(())) => End::Completed,
                        Ok(Err(_)) => End::Failed,
                        Err(_) => End::Timeout,
                    });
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

/// Новый поток сбрасывает предыдущий, поэтому после 01 оставляем следующие данные в очереди
/// до подтверждения вывода. Перебивание обходит эту очередь и возвращает новое поколение.
async fn drain(
    item: u64,
    events: &mut mpsc::Receiver<(u64, bool)>,
    interrupt: &mut watch::Receiver<u64>,
    gain: &mut watch::Receiver<f32>,
    set_gain: impl Fn(f32),
) -> io::Result<Option<u64>> {
    let deadline = tokio::time::sleep(DRAIN_LIMIT);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            biased;
            changed = interrupt.changed() => {
                changed.map_err(|_| io::ErrorKind::BrokenPipe)?;
                return Ok(Some(*interrupt.borrow_and_update()));
            }
            _ = &mut deadline => return Err(io::ErrorKind::TimedOut.into()),
            event = events.recv() => match event {
                Some((id, _)) if id != item => {}
                Some((_, true)) => return Ok(None),
                _ => return Err(io::ErrorKind::BrokenPipe.into()),
            },
            changed = gain.changed() => {
                changed.map_err(|_| io::ErrorKind::BrokenPipe)?;
                set_gain(*gain.borrow_and_update());
            }
        }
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
    let mut generation = 0;
    loop {
        tokio::select! {
            biased;
            changed = rx.interrupt.changed() => {
                changed.map_err(|_| io::ErrorKind::BrokenPipe)?;
                generation = *rx.interrupt.borrow_and_update();
                sink = None;
                speaker.interrupt();
            }
            event = events.recv() => match event {
                Some((id, _)) if id != item || sink.is_none() => {}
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
                    [1] | [2] => {
                        if sink.is_some() {
                            sink = None;
                            speaker.end();
                            if let Some(next) = drain(
                                item,
                                &mut events,
                                &mut rx.interrupt,
                                &mut gain,
                                |value| speaker.gain(value),
                            ).await? {
                                generation = next;
                                speaker.interrupt();
                                continue;
                            }
                        }
                        if packet[0] == 2 {
                            return Ok(());
                        }
                    }
                    audio if audio.len().is_multiple_of(4) => {
                        if sink.is_none() {
                            item += 1;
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

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn next_turn_waits_for_current_output() {
        let (out, mut events) = mpsc::channel(2);
        let (_ctl, mut interrupt) = watch::channel(0);
        let (level, mut gain) = watch::channel(1.0);
        let applied = Cell::new(1.0);
        let apply = |v| applied.set(v);
        out.try_send((1, true)).unwrap();
        level.send_replace(0.25);
        let (result, ()) = tokio::join!(
            drain(2, &mut events, &mut interrupt, &mut gain, apply),
            async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                assert_eq!(applied.get(), 0.25);
                out.try_send((2, true)).unwrap();
            }
        );
        assert_eq!(result.unwrap(), None);
        assert!(events.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn interrupt_takes_priority_over_played_out() {
        let (out, mut events) = mpsc::channel(1);
        let (ctl, mut interrupt) = watch::channel(0);
        let (_level, mut gain) = watch::channel(1.0);
        out.try_send((1, true)).unwrap();
        ctl.send_replace(3);
        let result = drain(1, &mut events, &mut interrupt, &mut gain, |_| {}).await;
        assert_eq!(result.unwrap(), Some(3));
    }

    #[tokio::test(start_paused = true)]
    async fn gain_changes_do_not_extend_drain_timeout() {
        let (_out, mut events) = mpsc::channel(1);
        let (_ctl, mut interrupt) = watch::channel(0);
        let (level, mut gain) = watch::channel(1.0);
        let start = tokio::time::Instant::now();
        let (result, ()) = tokio::join!(
            drain(1, &mut events, &mut interrupt, &mut gain, |_| {}),
            async {
                tokio::time::sleep(Duration::from_secs(4)).await;
                level.send_replace(0.5);
            }
        );
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(start.elapsed() < Duration::from_secs(6));
    }
}
