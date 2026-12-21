use crate::{Error, LIMIT, Session, Value};
use std::{
    net::{Shutdown, TcpStream},
    sync::{
        Mutex,
        mpsc::{self, Receiver, SyncSender},
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

type Reply = Result<(Value, usize), Error>;
pub struct Job(Receiver<Reply>);
impl Job {
    pub fn wait(self) -> Result<Value, Error> {
        self.measured().map(|(v, _)| v)
    }
    pub fn measured(self) -> Reply {
        self.0.recv().unwrap_or(Err(Error::Closed))
    }
}
struct Call {
    q: Vec<u8>,
    until: Instant,
    reply: SyncSender<Reply>,
}
/// One socket, one bounded FIFO. Connection loss never replays requests.
pub struct Owner {
    epoch: u64,
    interrupt: TcpStream,
    queue: Option<SyncSender<Call>>,
    events: Mutex<Receiver<Value>>,
    worker: Option<JoinHandle<()>>,
}
impl Session {
    pub fn owner(mut self) -> Result<Owner, Error> {
        let epoch = self.epoch();
        let interrupt = self.interrupt()?;
        let (tx, rx) = mpsc::sync_channel::<Call>(4);
        let (events, inbox) = mpsc::sync_channel(2);
        let worker = Builder::new().name("q-session".into()).spawn(move || {
            loop {
                let call = match rx.recv_timeout(Duration::from_secs(1)) {
                    Ok(call) => call,
                    Err(mpsc::RecvTimeoutError::Timeout) if !self.idle_eof() => continue,
                    Err(_) => break,
                };
                if Instant::now() >= call.until {
                    let _ = call.reply.send(Err(Error::Deadline));
                    continue;
                }
                let result = self.run(&call.q, call.until, |value| {
                    events.try_send(value).map_err(|_| Error::Limit)
                });
                let result = match result {
                    Err(Error::Deadline | Error::Transport) => Err(Error::Unknown),
                    other => other,
                };
                let _ = call.reply.send(result);
                if self.is_closed() {
                    break;
                }
            }
        })?;
        Ok(Owner {
            epoch,
            interrupt,
            queue: Some(tx),
            events: Mutex::new(inbox),
            worker: Some(worker),
        })
    }
}
impl Owner {
    pub fn is_finished(&self) -> bool {
        self.worker.as_ref().is_none_or(JoinHandle::is_finished)
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn submit(&self, q: &[u8], timeout: Duration) -> Result<Job, Error> {
        if q.len() > LIMIT - 14 {
            return Err(Error::Limit);
        }
        let until = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Configuration)?;
        let (reply, rx) = mpsc::sync_channel(1);
        self.queue
            .as_ref()
            .ok_or(Error::Closed)?
            .try_send(Call {
                q: q.to_vec(),
                until,
                reply,
            })
            .map_err(|e| match e {
                mpsc::TrySendError::Full(_) => Error::Limit,
                mpsc::TrySendError::Disconnected(_) => Error::Closed,
            })?;
        Ok(Job(rx))
    }
    pub fn event(&self) -> Option<Value> {
        self.events.lock().ok()?.try_recv().ok()
    }
    /// Abandon this epoch. A sent request may still be running on the server.
    pub fn stop_waiting(&self) {
        let _ = self.interrupt.shutdown(Shutdown::Both);
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.queue.take();
        self.stop_waiting();
        if let Some(t) = self.worker.take() {
            let _ = t.join();
        }
    }
}
