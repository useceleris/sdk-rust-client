use super::*;

impl ChannelShared {
    /// Runs one attempt: fresh credentials, the handshake, then installing the
    /// socket. On success the channel is connected and, for a reconnect, the
    /// recovery event is queued, all before any received message is routed.
    pub(super) async fn establish_connection(
        self: &Arc<Self>,
        generation: u64,
        reason: CredentialReason,
        retry_index: u32,
    ) -> Result<(), CelerisError> {
        let reconnect = matches!(reason, CredentialReason::Reconnect { .. });

        let deadline_span = if reconnect {
            self.client.reconnect_timeout
        } else {
            self.client.connect_timeout
        };

        let deadline = Instant::now() + deadline_span;
        let (cancel, cancelled) = oneshot::channel();

        {
            let mut inner = self.lock();

            if generation != inner.generation {
                return Err(cancelled_attempt());
            }

            inner.attempt_cancel = Some(cancel);
        }

        let request = CredentialRequest {
            channel_reference: self.reference.clone(),
            reason,
        };

        let opened = tokio::select! {
            biased;
            _ = cancelled => Err(cancelled_attempt()),
            () = sleep_until(deadline) => Err(CelerisError::Timeout(format!(
                "Connection attempt timed out after {} ms.",
                deadline_span.as_millis()
            ))),
            opened = self.open_socket(request) => opened,
        };

        let mut inner = self.lock();
        inner.attempt_cancel = None;
        let socket = opened?;

        if generation != inner.generation {
            return Err(cancelled_attempt());
        }

        inner.install_connection(socket);
        inner.connected_at = Instant::now();
        inner.outage = None;

        // Restoration goes through the queue, so it waits for writer room and
        // reaches the server before the publishes that waited for this socket.
        inner.restore_interests();
        inner.queue_state_change(ChannelState::Connected);

        if reconnect {
            let recovery = RecoveryEvent {
                retry_index,
                possible_gaps: true,
                possible_duplicates: true,
            };

            inner.queue_event(
                |listeners| Some(&listeners.recoveries),
                move |listener| listener(&recovery),
                true,
            );
        }

        Ok(())
    } // end method establish_connection

    /// Acquires credentials and performs the handshake. Every failure maps to
    /// fixed text: a provider's error and the dialer's error, which quotes the
    /// credential URL, are never passed on.
    async fn open_socket(&self, request: CredentialRequest) -> Result<WebSocket, CelerisError> {
        // A task of its own contains a provider's panic; aborting it when this
        // future is dropped cancels the provider.
        let mut provider = AbortOnDrop(tokio::spawn(
            self.client.credential_provider.provide(request),
        ));

        let credentials = match (&mut provider.0).await {
            Ok(Ok(credentials)) => credentials,
            Ok(Err(_)) | Err(_) => {
                return Err(CelerisError::Transport(
                    "Credential acquisition failed: the credential provider returned an error or panicked."
                        .to_owned(),
                ));
            }
        };

        validate_credentials(&credentials)?;

        let url = credential_url(
            &self.client.base_url,
            &self.client.app_id,
            &self.reference,
            &credentials,
        );

        (self.client.dial)(url).await.map_err(|()| {
            CelerisError::Transport(
                "WebSocket handshake failed: the server refused the connection or could not be reached. Check the base URL, the app id, the credentials and the channel reference."
                    .to_owned(),
            )
        })
    } // end method open_socket

    /// The retry delay is over: run the next reconnect attempt.
    pub(super) fn retry_elapsed(self: &Arc<Self>, token: u64) {
        let generation = {
            let mut inner = self.lock();

            if inner
                .retry_timer
                .as_ref()
                .is_none_or(|timer| timer.token != token)
            {
                return;
            }

            inner.retry_timer = None;
            inner.generation
        };

        tokio::spawn(Arc::clone(self).run_reconnect_attempt(generation));
    } // end method retry_elapsed

    async fn run_reconnect_attempt(self: Arc<Self>, generation: u64) {
        let (retry_index, reason) = {
            let inner = self.lock();

            let Some(outage) = inner.outage.filter(|_| generation == inner.generation) else {
                return;
            };

            let reason = CredentialReason::Reconnect {
                disconnected_at: outage.wall,
                replay_lookback: replay_lookback(outage.started.elapsed()),
            };

            (inner.retries_used, reason)
        };

        let result = self
            .establish_connection(generation, reason, retry_index)
            .await;

        if let Err(error) = result {
            let mut inner = self.lock();

            if generation == inner.generation {
                if matches!(error, CelerisError::Transport(_) | CelerisError::Timeout(_)) {
                    inner.retries_used += 1;

                    if inner.retries_used >= self.client.maximum_reconnect_attempts {
                        inner.fail_terminal(error);
                    } else {
                        inner.schedule_retry();
                    }
                } else {
                    inner.fail_terminal(error);
                }
            }
        }

        self.dispatch_events();
    } // end method run_reconnect_attempt

    pub(crate) fn subscribe(
        self: &Arc<Self>,
        kind: InterestKind,
        segment_id: &str,
    ) -> Result<Subscription, CelerisError> {
        self.lock().add_interest(kind, segment_id)?;

        Ok(Subscription::new(Arc::clone(self), kind, segment_id))
    } // end method subscribe

    pub(crate) async fn publish(
        self: &Arc<Self>,
        segment_id: &str,
        payload: &[u8],
        message_id: &str,
    ) -> Result<(), CelerisError> {
        // Encoding copies up to 2 MiB, so it happens without the lock. Its
        // failure is still reported in the reference's order, after the
        // connection check.
        let encoded = encode_publish(segment_id, Some(message_id), payload);

        let (publish, result) = {
            let mut inner = self.lock();

            // While reconnecting the publish waits in the queue for the next
            // socket (QUEUE-01).
            let connected =
                inner.state == ChannelState::Connected && inner.current_connection.is_some();

            if !connected && inner.state != ChannelState::Reconnecting {
                return Err(CelerisError::NotConnected(format!(
                    "Channel is not connected; it is {}.",
                    inner.state
                )));
            }

            inner.queue_publish(segment_id, message_id, encoded?)?
        };

        // Dropping this future takes the publish back; once it settled, that
        // does nothing.
        let _withdraw = WithdrawPublish {
            channel: Arc::clone(self),
            publish,
        };

        result.await.unwrap_or_else(|_| Err(closed_before_sent()))
    } // end method publish

    /// Settles a publish whose caller stopped waiting. A rate limit can requeue
    /// a publish still in the writer, so it may have a copy queued and copies
    /// in the writer at once: every copy not yet written is taken back. No
    /// later rate limit resends it.
    fn cancel_publish(&self, publish: &Arc<QueuedPublish>) {
        let mut inner = self.lock();

        if publish.is_settled() {
            return;
        }

        let connection_id = publish.connection();
        let withdrawn = inner.withdraw_publish(publish);

        let (removed, writing) = connection_id
            .and_then(|id| inner.connection_mut(id))
            .map_or((false, false), |connection| {
                connection.remove_publish(publish)
            });

        if writing {
            publish.settle(Err(CelerisError::DeliveryUnknown(
                "The publish was dropped while the socket was writing it, so it may or may not have been sent."
                    .to_owned(),
            )));
        } else if withdrawn || removed {
            publish.settle(Err(CelerisError::Cancelled(
                "The publish was dropped before it was sent.".to_owned(),
            )));
        } else {
            return;
        }

        inner.forget_publish(publish);

        // The room taken back from the writer may let a waiting command through.
        if removed && connection_id == inner.current_connection {
            inner.drain();
        }
    } // end method cancel_publish

    pub(crate) async fn query_presence(
        self: &Arc<Self>,
        segment_id: &str,
        page: i32,
        per_page: i32,
    ) -> Result<PresencePage, CelerisError> {
        let (request_id, result) = {
            let mut inner = self.lock();

            let connection_id = match inner.current_connection {
                Some(id) if inner.state == ChannelState::Connected => id,
                _ => {
                    return Err(CelerisError::NotConnected(format!(
                        "Channel is not connected; it is {}.",
                        inner.state
                    )));
                }
            };

            if inner.pending_presence.is_some() {
                return Err(CelerisError::OperationInProgress(
                    "A presence query is already in flight; wait for it to settle before starting another."
                        .to_owned(),
                ));
            }

            inner.presence_request_count += 1;
            let request_id = inner.presence_request_count.to_string();
            let data: Bytes = encode_presence_list(segment_id, page, per_page, &request_id)?;

            // A query that the writer refuses fails without taking the slot.
            inner.send_now(connection_id, data)?;

            // A timed-out or dropped query frees its slot and leaves the
            // connection alone: a late reply carries the old request id and is
            // dropped.
            let (sender, receiver) = oneshot::channel();
            let timer = inner.start_timer(
                self.client.presence_query_timeout,
                ChannelShared::presence_timed_out,
            );

            inner.pending_presence = Some(PendingPresence {
                request_id: request_id.clone(),
                result: sender,
                timer,
            });

            (request_id, receiver)
        };

        // Dropping this future frees the slot; once the query settled, that
        // does nothing.
        let _abandon = AbandonPresenceQuery {
            channel: Arc::clone(self),
            request_id,
        };

        result
            .await
            .unwrap_or_else(|_| Err(connection_lost_during_query()))
    } // end method query_presence

    fn presence_timed_out(self: &Arc<Self>, token: u64) {
        let mut inner = self.lock();

        let current = inner
            .pending_presence
            .as_ref()
            .is_some_and(|pending| pending.timer.token == token);

        if current {
            let error = CelerisError::Timeout(format!(
                "Presence query timed out after {} ms.",
                self.client.presence_query_timeout.as_millis()
            ));

            inner.reject_pending_presence(error);
        }
    } // end method presence_timed_out
} // end impl ChannelShared

/// Takes back a publish when the caller drops the future of `publish`.
struct WithdrawPublish {
    channel: Arc<ChannelShared>,
    publish: Arc<QueuedPublish>,
} // end struct WithdrawPublish

impl Drop for WithdrawPublish {
    fn drop(&mut self) {
        self.channel.cancel_publish(&self.publish);
    } // end method drop
} // end impl Drop for WithdrawPublish

/// Frees the query slot when the caller drops the future of a presence query.
struct AbandonPresenceQuery {
    channel: Arc<ChannelShared>,
    request_id: String,
} // end struct AbandonPresenceQuery

impl Drop for AbandonPresenceQuery {
    fn drop(&mut self) {
        let mut inner = self.channel.lock();
        let cancelled = CelerisError::Cancelled("The presence query was dropped.".to_owned());
        inner.settle_pending_presence(&self.request_id, Err(cancelled));
    } // end method drop
} // end impl Drop for AbandonPresenceQuery

/// Aborts a task when dropped.
struct AbortOnDrop<Output>(JoinHandle<Output>);

impl<Output> Drop for AbortOnDrop<Output> {
    fn drop(&mut self) {
        self.0.abort();
    } // end method drop
} // end impl Drop for AbortOnDrop

/// Remembers the most recently delivered message ids, a window of them. It
/// survives reconnects, which absorbs replay duplicates, and clears on connect
/// (REV-01).
#[derive(Default)]
pub(super) struct DeduplicationWindow {
    identifiers: HashSet<String>,
    order: VecDeque<String>,
} // end struct DeduplicationWindow

impl DeduplicationWindow {
    /// Returns `false` for an id already in the window. A new one is recorded,
    /// and the oldest leaves once the window holds `limit` ids.
    pub(super) fn record_if_new(&mut self, identifier: &str, limit: usize) -> bool {
        if self.identifiers.contains(identifier) {
            return false;
        }

        self.identifiers.insert(identifier.to_owned());
        self.order.push_back(identifier.to_owned());

        if self.order.len() > limit
            && let Some(oldest) = self.order.pop_front()
        {
            self.identifiers.remove(&oldest);
        }

        true
    } // end method record_if_new

    pub(super) fn clear(&mut self) {
        self.identifiers.clear();
        self.order.clear();
    } // end method clear
} // end impl DeduplicationWindow
