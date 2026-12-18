// Copyright 2026 The Matrix.org Foundation C.I.C.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use eyeball::{ObservableWriteGuard, SharedObservable, Subscriber};
use eyeball_im::{ObservableVector, VectorDiff, VectorSubscriberBatchedStream};
use futures_util::future::join_all;
use imbl::Vector;
use matrix_sdk::{
    Result, Room,
    deserialized_responses::TimelineEvent,
    event_cache::{EventsOrigin, RoomEventCacheUpdate, Subscriber as EventCacheSubscriber},
    locks::Mutex,
    paginators::PaginationToken,
    room::ListThreadsOptions,
    task_monitor::BackgroundTaskHandle,
};
use matrix_sdk_common::{
    deserialized_responses::ThreadSummary, serde_helpers::extract_thread_root,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedUserId,
    events::{
        AnySyncMessageLikeEvent, AnySyncTimelineEvent, SyncMessageLikeEvent,
        room::message::Relation,
    },
    serde::Raw,
};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{error, trace, warn};

use crate::timeline::{Profile, TimelineDetails, TimelineItemContent, traits::RoomDataProvider};

/// Each `ThreadListItem` represents one thread root event in the room. The
/// fields are pre-resolved from the raw homeserver response: the sender's
/// profile is fetched eagerly and the event content is parsed into a
/// [`TimelineItemContent`] so that consumers can render the item without any
/// additional work.
///
/// `ThreadListItem`s are accumulated inside
/// [`super::thread_list_service::ThreadListService`] as pages are fetched via
/// [`super::thread_list_service::ThreadListService::paginate`].
#[derive(Clone, Debug)]
pub struct ThreadListItem {
    /// The thread root event.
    pub root_event: ThreadListItemEvent,

    /// The latest event in the thread (i.e. the most recent reply), if
    /// available.
    ///
    /// This is initially populated from the server's bundled thread summary
    /// and is updated in real time as new events arrive via sync.
    pub latest_event: Option<ThreadListItemEvent>,

    /// The number of replies in this thread (excluding the root event).
    ///
    /// This is initially populated from the server's bundled thread summary
    /// and is updated in real time as new events arrive via sync.
    pub num_replies: u32,
}

/// Information about an event in a thread (either the root or the latest
/// reply).
#[derive(Clone, Debug)]
pub struct ThreadListItemEvent {
    /// The event ID.
    pub event_id: OwnedEventId,

    /// The timestamp of the event.
    pub timestamp: MilliSecondsSinceUnixEpoch,

    /// The sender of the event.
    pub sender: OwnedUserId,

    /// Whether the event was sent by the current user.
    pub is_own: bool,

    /// The sender's profile (display name and avatar URL).
    pub sender_profile: TimelineDetails<Profile>,

    /// The parsed content of the event, if available.
    ///
    /// `None` when the event could not be deserialized into a known
    /// [`TimelineItemContent`] variant (e.g. an unsupported or redacted event
    /// type).
    pub content: Option<TimelineItemContent>,
}

/// The pagination state of a [`ThreadListService`].
#[cfg_attr(feature = "uniffi", derive(uniffi::Enum))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ThreadListPaginationState {
    /// The list is idle (not currently loading).
    Idle {
        /// Whether the end of the thread list has been reached (no more pages
        /// to load).
        end_reached: bool,
    },
    /// The list is currently loading the next page.
    Loading,
}

/// An error that occurred while using a [`ThreadListService`].
#[derive(Debug, thiserror::Error)]
pub enum ThreadListServiceError {
    /// An error from the underlying Matrix SDK.
    #[error(transparent)]
    Sdk(#[from] matrix_sdk::Error),
}

/// A paginated list of threads for a given room.
///
/// `ThreadListService` provides an observable, paginated list of
/// [`ThreadListItem`]s. It exposes methods to paginate forward through the
/// thread list as well as subscribe to state changes.
///
/// When created, the service automatically starts a background task that
/// listens to room event cache updates (from `/sync` and other sources).
/// New replies bump loaded threads and trigger a refresh of the server's head
/// page so recently active threads can be inserted even before pagination
/// reaches them.
///
/// # Example
///
/// ```no_run
/// use matrix_sdk::Room;
/// use matrix_sdk_ui::timeline::thread_list_service::{
///     ThreadListPaginationState, ThreadListService,
/// };
///
/// # async {
/// # let room: Room = todo!();
/// let service = ThreadListService::new(room);
///
/// assert_eq!(
///     service.pagination_state(),
///     ThreadListPaginationState::Idle { end_reached: false }
/// );
///
/// service.paginate().await.unwrap();
///
/// let items = service.items();
/// # anyhow::Ok(()) };
/// ```
pub struct ThreadListService {
    /// The room whose threads are being listed.
    room: Room,

    /// The pagination token used to fetch subsequent pages.
    token: AsyncMutex<PaginationToken>,

    /// The current pagination state.
    pagination_state: SharedObservable<ThreadListPaginationState>,

    /// The current list of thread items.
    items: Arc<Mutex<ObservableVector<ThreadListItem>>>,

    /// Whether a page has been loaded since creation or the last reset. Live
    /// updates only add threads to a loaded list, so that the first page is
    /// not mistaken for already loaded.
    first_page_loaded: Arc<AtomicBool>,

    /// Handle to the background task listening for event cache updates.
    /// Dropping this aborts the task.
    _event_cache_task: BackgroundTaskHandle,
}

impl ThreadListService {
    /// Creates a new [`ThreadListService`] for the given room.
    ///
    /// This immediately spawns a background task that listens to the room's
    /// event cache for live updates. The task self-bootstraps by performing
    /// the async event cache subscription internally.
    pub fn new(room: Room) -> Self {
        let items: Arc<Mutex<ObservableVector<ThreadListItem>>> =
            Arc::new(Mutex::new(ObservableVector::new()));
        let first_page_loaded = Arc::new(AtomicBool::new(false));

        let client = room.client();

        let event_cache_task = client
            .task_monitor()
            .spawn_infinite_task("thread_list_service::event_cache_listener", {
                let room = room.clone();
                let items = items.clone();
                let first_page_loaded = first_page_loaded.clone();
                let client = client.clone();

                async move {
                    // Obtain the room event cache and a subscriber.
                    if let Some(event_cache) = client.event_cache()
                        && let Ok((room_event_cache, _event_cache_drop_handles)) =
                            event_cache.room(room.room_id()).await
                        && let Ok((_initial_events, mut subscriber)) =
                            room_event_cache.subscribe().await
                    {
                        trace!("ThreadListService: event cache listener started");

                        Self::event_cache_listener_loop(
                            &room,
                            &mut subscriber,
                            items,
                            first_page_loaded,
                        )
                        .await;
                    } else {
                        error!(
                            "ThreadListService: failed to subscribe to room event cache, \
                                 live updates will not work"
                        );
                    }
                }
            })
            .abort_on_drop();

        Self {
            room,
            token: AsyncMutex::new(PaginationToken::None),
            pagination_state: SharedObservable::new(ThreadListPaginationState::Idle {
                end_reached: false,
            }),
            items,
            first_page_loaded,
            _event_cache_task: event_cache_task,
        }
    }

    /// Returns the current pagination state.
    pub fn pagination_state(&self) -> ThreadListPaginationState {
        self.pagination_state.get()
    }

    /// Subscribes to pagination state updates.
    ///
    /// The returned [`Subscriber`] will emit a new value every time the
    /// pagination state changes.
    pub fn subscribe_to_pagination_state_updates(&self) -> Subscriber<ThreadListPaginationState> {
        self.pagination_state.subscribe()
    }

    /// Returns the current list of thread items as a snapshot.
    pub fn items(&self) -> Vec<ThreadListItem> {
        self.items.lock().iter().cloned().collect()
    }

    /// Subscribes to updates of the thread item list.
    ///
    /// Returns a snapshot of the current items alongside a batched stream of
    /// [`eyeball_im::VectorDiff`]s that describe subsequent changes.
    pub fn subscribe_to_items_updates(
        &self,
    ) -> (Vector<ThreadListItem>, VectorSubscriberBatchedStream<ThreadListItem>) {
        self.items.lock().subscribe().into_values_and_batched_stream()
    }

    /// Fetches the next page of threads, appending the results to the item
    /// list.
    ///
    /// - If the list is already loading or the end has been reached, this
    ///   method returns immediately with `Ok(())`.
    /// - On a network/SDK error the pagination state is reset to `Idle {
    ///   end_reached: false }` and the error is propagated.
    pub async fn paginate(&self) -> Result<(), ThreadListServiceError> {
        // Guard: do nothing if we are already loading or have reached the end.
        {
            let mut pagination_state = self.pagination_state.write();

            match *pagination_state {
                ThreadListPaginationState::Idle { end_reached: true }
                | ThreadListPaginationState::Loading => return Ok(()),
                _ => {}
            }

            ObservableWriteGuard::set(&mut pagination_state, ThreadListPaginationState::Loading);
        }

        let mut pagination_token = self.token.lock().await;

        // Build the options for this page, using the current token if we have
        // one.
        let from = match &*pagination_token {
            PaginationToken::HasMore(token) => Some(token.clone()),
            _ => None,
        };

        let opts = ListThreadsOptions { from, ..Default::default() };

        match self.load_thread_list(opts).await {
            Ok(thread_list) => {
                // Update the pagination token based on whether there are more
                // pages.
                *pagination_token = match &thread_list.prev_batch_token {
                    Some(token) => PaginationToken::HasMore(token.clone()),
                    None => PaginationToken::HitEnd,
                };

                let end_reached = thread_list.prev_batch_token.is_none();
                self.first_page_loaded.store(true, Ordering::Release);

                // Merge the page without duplicating roots or replacing newer
                // live state.
                let mut items = self.items.lock();
                for mut page_item in thread_list.items {
                    if let Some(index) = items
                        .iter()
                        .position(|item| item.root_event.event_id == page_item.root_event.event_id)
                    {
                        let existing = &items[index];
                        page_item.num_replies = page_item.num_replies.max(existing.num_replies);
                        if let Some(existing_latest) = &existing.latest_event {
                            let page_is_newer =
                                page_item.latest_event.as_ref().is_some_and(|page_latest| {
                                    page_latest.timestamp > existing_latest.timestamp
                                });
                            if !page_is_newer {
                                page_item.latest_event = existing.latest_event.clone();
                            }
                        }
                        items.set(index, page_item);
                    } else {
                        items.push_back(page_item);
                    }
                }
                drop(items);

                self.pagination_state.set(ThreadListPaginationState::Idle { end_reached });

                Ok(())
            }
            Err(err) => {
                self.pagination_state.set(ThreadListPaginationState::Idle { end_reached: false });
                Err(ThreadListServiceError::Sdk(err))
            }
        }
    }

    /// Resets the service back to its initial state.
    ///
    /// Clears all loaded items, discards the current pagination token, and
    /// sets the pagination state to `Idle { end_reached: false }`.  The next
    /// call to [`Self::paginate`] will therefore start from the beginning of
    /// the thread list.
    pub async fn reset(&self) {
        let mut pagination_token = self.token.lock().await;
        *pagination_token = PaginationToken::None;

        self.first_page_loaded.store(false, Ordering::Release);
        self.items.lock().clear();

        self.pagination_state.set(ThreadListPaginationState::Idle { end_reached: false });
    }

    async fn load_thread_list(&self, opts: ListThreadsOptions) -> Result<ThreadList> {
        let thread_roots = self.room.list_threads(opts).await?;

        let list_items = join_all(
            thread_roots
                .chunk
                .into_iter()
                .map(|timeline_event| Self::build_thread_list_item(&self.room, timeline_event))
                .collect::<Vec<_>>(),
        )
        .await
        .into_iter()
        .flatten()
        .collect();

        Ok(ThreadList { items: list_items, prev_batch_token: thread_roots.prev_batch_token })
    }

    pub(crate) async fn build_thread_list_item(
        room: &Room,
        timeline_event: TimelineEvent,
    ) -> Option<ThreadListItem> {
        // Extract thread summary info before consuming the event.
        let thread_summary_with_latest_event = timeline_event.thread_summary_with_latest_event();

        // Build the root event using the same logic as latest events.
        let root_event = Self::build_event(room, timeline_event).await?;

        // Build `latest_event` and `num_replies`.
        let mut num_replies = 0;
        let mut latest_event = None;

        if let Some((thread_summary, latest_timeline_event)) = thread_summary_with_latest_event {
            num_replies = thread_summary.num_replies;
            latest_event = Self::build_event(room, latest_timeline_event).await;
        }

        Some(ThreadListItem { root_event, latest_event, num_replies })
    }

    /// Build a [`ThreadListItemEvent`] from a [`TimelineEvent`].
    async fn build_event(
        room: &Room,
        timeline_event: TimelineEvent,
    ) -> Option<ThreadListItemEvent> {
        let event_id = timeline_event.event_id()?.to_owned();
        // A bundled reply is newer than its root. The generic bundled-event
        // timestamp is capped at the root timestamp, so use the reply's own
        // timestamp here (still clamped to now for malicious future values).
        let timestamp = timeline_event
            .raw()
            .get_field::<MilliSecondsSinceUnixEpoch>("origin_server_ts")
            .ok()
            .flatten()
            .map(|timestamp| timestamp.min(MilliSecondsSinceUnixEpoch::now()))
            .or_else(|| timeline_event.timestamp())?;
        let sender = timeline_event.sender()?;
        let is_own = room.own_user_id() == sender;
        let sender_profile =
            TimelineDetails::from_initial_value(Profile::load(room, &sender).await);
        let edit_content = edit_content(timeline_event.raw());
        let content = match TimelineItemContent::from_event(room, timeline_event).await {
            Some(content) => Some(content),
            // A thread summary's latest reply may be an edit: show the edited
            // content, as the timeline's thread summary does.
            None => edit_content,
        };
        Some(ThreadListItemEvent { event_id, timestamp, sender, is_own, sender_profile, content })
    }

    /// The main loop of the event-cache listener task.
    ///
    /// Listens for sync replies, updates loaded threads, and refreshes the
    /// server's head page to discover newly active threads.
    async fn event_cache_listener_loop(
        room: &Room,
        subscriber: &mut EventCacheSubscriber<RoomEventCacheUpdate>,
        items: Arc<Mutex<ObservableVector<ThreadListItem>>>,
        first_page_loaded: Arc<AtomicBool>,
    ) {
        use tokio::sync::broadcast::error::RecvError;

        let mut last_seen_events =
            HashMap::<OwnedEventId, (MilliSecondsSinceUnixEpoch, HashSet<OwnedEventId>)>::new();
        let mut pending_refresh = HashMap::<OwnedEventId, (ThreadListItemEvent, u32)>::new();

        loop {
            let update = match subscriber.recv().await {
                Ok(update) => update,
                Err(RecvError::Closed) => {
                    error!("ThreadListService: event cache channel closed, stopping listener");
                    break;
                }
                Err(RecvError::Lagged(n)) => {
                    // Skipped updates may have carried new replies or thread
                    // summaries: resynchronise the newest threads.
                    warn!("ThreadListService: lagged behind {n} event cache updates, refreshing");
                    if first_page_loaded.load(Ordering::Acquire) {
                        Self::refresh_head(room, &items).await;
                    }
                    continue;
                }
            };

            let new_events = match update {
                RoomEventCacheUpdate::UpdateTimelineEvents(timeline_diffs)
                    if matches!(&timeline_diffs.origin, EventsOrigin::Sync) =>
                {
                    Self::collect_events_from_diffs(timeline_diffs.diffs)
                }
                RoomEventCacheUpdate::UpdateThreadSummary { thread_root, thread_summary } => {
                    // The event cache recomputed the summary from the thread's
                    // own events, including edits and replies that the room
                    // diffs do not describe: this is what the timeline shows.
                    Self::apply_thread_summary(
                        room,
                        &items,
                        first_page_loaded.load(Ordering::Acquire),
                        thread_root,
                        thread_summary,
                    )
                    .await;
                    continue;
                }
                _ => continue,
            };
            let mut new_replies = HashMap::<OwnedEventId, (ThreadListItemEvent, u32)>::new();
            for event in new_events {
                let Some(thread_root) = extract_thread_root(event.raw()) else { continue };
                let Some(latest_event) = Self::build_event(room, event).await else { continue };

                let current_latest = {
                    let guard = items.lock();
                    guard.iter().find(|item| item.root_event.event_id == thread_root).and_then(
                        |item| {
                            item.latest_event
                                .as_ref()
                                .map(|latest| (latest.timestamp, latest.event_id.clone()))
                        },
                    )
                };
                let current_is_same_or_newer =
                    current_latest.is_some_and(|(timestamp, event_id)| {
                        timestamp > latest_event.timestamp
                            || (timestamp == latest_event.timestamp
                                && event_id == latest_event.event_id)
                    });
                let already_seen = if let Some((timestamp, event_ids)) =
                    last_seen_events.get_mut(&thread_root)
                {
                    if latest_event.timestamp < *timestamp {
                        true
                    } else if latest_event.timestamp == *timestamp {
                        !event_ids.insert(latest_event.event_id.clone())
                    } else {
                        *timestamp = latest_event.timestamp;
                        event_ids.clear();
                        event_ids.insert(latest_event.event_id.clone());
                        false
                    }
                } else {
                    last_seen_events.insert(
                        thread_root.clone(),
                        (latest_event.timestamp, HashSet::from([latest_event.event_id.clone()])),
                    );
                    false
                };
                if current_is_same_or_newer || already_seen {
                    continue;
                }
                let count = pending_refresh
                    .get(&thread_root)
                    .map_or(1, |(_, count)| count.saturating_add(1));
                pending_refresh.insert(thread_root.clone(), (latest_event.clone(), count));
                let batch_count =
                    new_replies.get(&thread_root).map_or(1, |(_, count)| count.saturating_add(1));
                new_replies.insert(thread_root, (latest_event, batch_count));
            }

            for (thread_root, (latest_event, count)) in new_replies {
                let mut guard = items.lock();
                if let Some(index) =
                    guard.iter().position(|item| item.root_event.event_id == thread_root)
                {
                    let mut updated = guard[index].clone();
                    updated.latest_event = Some(latest_event);
                    updated.num_replies = updated.num_replies.saturating_add(count);
                    guard.set(index, updated);
                    if index != 0 {
                        let bumped = guard.remove(index);
                        guard.insert(0, bumped);
                    }
                }
            }

            if !pending_refresh.is_empty() {
                match room.list_threads(ListThreadsOptions::default()).await {
                    Ok(roots) => {
                        let refreshed = join_all(
                            roots
                                .chunk
                                .into_iter()
                                .map(|root| Self::build_thread_list_item(room, root))
                                .collect::<Vec<_>>(),
                        )
                        .await
                        .into_iter()
                        .flatten()
                        .collect::<Vec<_>>();
                        let mut refreshed_roots = Vec::new();
                        for (thread_root, (latest_event, count)) in &pending_refresh {
                            let Some(mut refreshed_item) = refreshed
                                .iter()
                                .find(|item| item.root_event.event_id == *thread_root)
                                .cloned()
                            else {
                                continue;
                            };
                            if refreshed_item.latest_event.as_ref().is_none_or(|current| {
                                current.event_id != latest_event.event_id
                                    && latest_event.timestamp > current.timestamp
                            }) {
                                refreshed_item.latest_event = Some(latest_event.clone());
                                refreshed_item.num_replies =
                                    refreshed_item.num_replies.saturating_add(*count);
                            }
                            let mut guard = items.lock();
                            if let Some(index) = guard
                                .iter()
                                .position(|item| item.root_event.event_id == *thread_root)
                            {
                                let existing = &guard[index];
                                if existing.latest_event.as_ref().is_some_and(|latest| {
                                    refreshed_item
                                        .latest_event
                                        .as_ref()
                                        .is_none_or(|new| new.timestamp < latest.timestamp)
                                }) {
                                    refreshed_item.latest_event = existing.latest_event.clone();
                                }
                                refreshed_item.num_replies =
                                    refreshed_item.num_replies.max(existing.num_replies);
                                guard.set(index, refreshed_item);
                                if index != 0 {
                                    let bumped = guard.remove(index);
                                    guard.insert(0, bumped);
                                }
                            } else if first_page_loaded.load(Ordering::Acquire) {
                                guard.insert(0, refreshed_item);
                            }
                            refreshed_roots.push(thread_root.clone());
                        }
                        for root in refreshed_roots {
                            pending_refresh.remove(&root);
                        }
                    }
                    Err(err) => {
                        warn!("ThreadListService: failed to refresh active threads: {err}");
                    }
                }
            }
        }
    }

    /// Applies a thread summary computed by the event cache to the list.
    ///
    /// The summary's latest reply replaces the item's latest event when it is
    /// newer. A thread whose latest reply changed, or that was not listed yet,
    /// moves to the top. Missing threads are only added to a loaded list.
    async fn apply_thread_summary(
        room: &Room,
        items: &Mutex<ObservableVector<ThreadListItem>>,
        can_insert: bool,
        thread_root: OwnedEventId,
        thread_summary: ThreadSummary,
    ) {
        let is_listed = items.lock().iter().any(|item| item.root_event.event_id == thread_root);
        if !is_listed && !can_insert {
            return;
        }

        let latest_event = match &thread_summary.latest_reply {
            Some(latest_reply) => match room.load_or_fetch_event(latest_reply, None).await {
                Ok(event) => Self::build_event(room, event).await,
                Err(err) => {
                    warn!("ThreadListService: failed to load latest thread reply: {err}");
                    None
                }
            },
            None => None,
        };

        let root_event = if is_listed {
            None
        } else {
            match room.load_or_fetch_event(&thread_root, None).await {
                Ok(event) => Self::build_event(room, event).await,
                Err(err) => {
                    warn!("ThreadListService: failed to load thread root: {err}");
                    return;
                }
            }
        };

        let mut guard = items.lock();
        match guard.iter().position(|item| item.root_event.event_id == thread_root) {
            Some(index) => {
                let mut updated = guard[index].clone();
                let latest_changed = latest_event.as_ref().is_some_and(|new| {
                    updated.latest_event.as_ref().is_none_or(|current| {
                        current.event_id != new.event_id && current.timestamp <= new.timestamp
                    })
                });
                if latest_changed {
                    updated.latest_event = latest_event;
                }
                // The event cache only counts the replies it stores, which can
                // be fewer than the server's bundled count.
                updated.num_replies = updated.num_replies.max(thread_summary.num_replies);
                guard.set(index, updated);
                if latest_changed && index != 0 {
                    let bumped = guard.remove(index);
                    guard.insert(0, bumped);
                }
            }
            None => {
                let Some(root_event) = root_event else { return };
                guard.insert(
                    0,
                    ThreadListItem {
                        root_event,
                        latest_event,
                        num_replies: thread_summary.num_replies,
                    },
                );
            }
        }
    }

    /// Re-fetches the newest page of threads and moves its threads to the top
    /// of the list, keeping the server's order.
    async fn refresh_head(room: &Room, items: &Mutex<ObservableVector<ThreadListItem>>) {
        let roots = match room.list_threads(ListThreadsOptions::default()).await {
            Ok(roots) => roots,
            Err(err) => {
                warn!("ThreadListService: failed to refresh the newest threads: {err}");
                return;
            }
        };
        let refreshed =
            join_all(roots.chunk.into_iter().map(|root| Self::build_thread_list_item(room, root)))
                .await;

        let mut guard = items.lock();
        // Insert the oldest first so that the newest ends up at the top.
        for refreshed_item in refreshed.into_iter().flatten().rev() {
            if let Some(index) = guard
                .iter()
                .position(|item| item.root_event.event_id == refreshed_item.root_event.event_id)
            {
                guard.remove(index);
            }
            guard.insert(0, refreshed_item);
        }
    }

    /// Extracts all events from a list of [`VectorDiff`]s.
    fn collect_events_from_diffs(
        diffs: Vec<VectorDiff<matrix_sdk_base::event_cache::Event>>,
    ) -> Vec<matrix_sdk_base::event_cache::Event> {
        let mut events = Vec::new();

        for diff in diffs {
            match diff {
                VectorDiff::Append { values } => events.extend(values),
                VectorDiff::PushBack { value }
                | VectorDiff::PushFront { value }
                | VectorDiff::Insert { value, .. }
                | VectorDiff::Set { value, .. } => events.push(value),
                VectorDiff::Reset { values } => events.extend(values),
                // These diffs don't carry new events.
                VectorDiff::Clear
                | VectorDiff::PopBack
                | VectorDiff::PopFront
                | VectorDiff::Remove { .. }
                | VectorDiff::Truncate { .. } => {}
            }
        }

        events
    }
}

/// The new content of a message edit, if `event` is one.
fn edit_content(event: &Raw<AnySyncTimelineEvent>) -> Option<TimelineItemContent> {
    let AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
        SyncMessageLikeEvent::Original(event),
    )) = event.deserialize().ok()?
    else {
        return None;
    };
    let Some(Relation::Replacement(replacement)) = event.content.relates_to else {
        return None;
    };
    let new_content = replacement.new_content;
    Some(TimelineItemContent::message(new_content.msgtype, new_content.mentions, None, None, None))
}

/// A structure wrapping a Thread List endpoint response i.e.
/// [`ThreadListItem`]s and the current pagination token.
#[derive(Clone, Debug)]
struct ThreadList {
    /// The thread-root events that belong to this page of results.
    pub items: Vec<ThreadListItem>,

    /// Opaque pagination token returned by the homeserver.
    pub prev_batch_token: Option<String>,
}

#[cfg(test)]
mod tests {
    use std::{pin::pin, time::Duration};

    use assert_matches::assert_matches;
    use matrix_sdk::test_utils::mocks::MatrixMockServer;
    use matrix_sdk_test::{JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{
        event_id,
        events::{
            AnyTimelineEvent,
            room::{
                encrypted::{
                    EncryptedEventScheme, MegolmV1AesSha2ContentInit, RoomEncryptedEventContent,
                },
                message::{MessageType, RedactedRoomMessageEventContent},
            },
        },
        room_id,
        serde::Raw,
        user_id,
    };
    use serde_json::json;
    use stream_assert::{assert_next_matches, assert_pending};
    use tokio::time::sleep;
    use wiremock::ResponseTemplate;

    use super::{ThreadListPaginationState, ThreadListService};
    use crate::timeline::{MsgLikeContent, MsgLikeKind, TimelineItemContent};

    #[async_test]
    async fn test_initial_state() {
        let server = MatrixMockServer::new().await;
        let service = make_service(&server).await;

        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: false }
        );
        assert!(service.items().is_empty());
    }

    #[async_test]
    async fn test_pagination() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");

        let f = EventFactory::new().room(room_id).sender(sender_id);

        let eid1 = event_id!("$1");
        let eid2 = event_id!("$2");

        server
            .mock_room_threads()
            .ok(
                vec![f.text_msg("Thread root 1").event_id(eid1).into_raw()],
                Some("next_page_token".to_owned()),
            )
            .mock_once()
            .mount()
            .await;

        server
            .mock_room_threads()
            .match_from("next_page_token")
            .ok(vec![f.text_msg("Thread root 2").event_id(eid2).into_raw()], None)
            .mock_once()
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        service.paginate().await.expect("first paginate failed");

        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: false }
        );
        assert_eq!(service.items().len(), 1);
        assert_eq!(service.items()[0].root_event.event_id, eid1);

        service.paginate().await.expect("second paginate failed");

        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: true }
        );
        assert_eq!(service.items().len(), 2);
        assert_eq!(service.items()[1].root_event.event_id, eid2);
    }

    #[async_test]
    async fn test_pagination_end_reached() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let eid1 = event_id!("$1");

        server
            .mock_room_threads()
            .ok(vec![f.text_msg("Thread root").event_id(eid1).into_raw()], None)
            .mock_once()
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        service.paginate().await.expect("paginate failed");
        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: true }
        );
        assert_eq!(service.items().len(), 1);

        service.paginate().await.expect("second paginate should be a no-op");
        assert_eq!(service.items().len(), 1);
        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: true }
        );
    }

    /// Two concurrent calls to [`ThreadListService::paginate`] must not result
    /// in two concurrent HTTP requests. The second call should detect that a
    /// pagination is already in progress (state is `Loading`) and return
    /// immediately without making another network request.
    #[async_test]
    async fn test_concurrent_pagination_is_not_possible() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let eid1 = event_id!("$1");

        // Set up a slow mock response so both `paginate()` calls overlap in
        // flight. Using `expect(1)` means the test will panic during server
        // teardown if the endpoint is hit more than once.
        let chunk: Vec<Raw<AnyTimelineEvent>> =
            vec![f.text_msg("Thread root").event_id(eid1).into_raw()];
        server
            .mock_room_threads()
            .with_delay(Duration::from_millis(100))
            .ok(chunk, None)
            .expect(1)
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        // Run two paginations concurrently.
        let (first, second) = tokio::join!(service.paginate(), service.paginate());

        first.expect("first paginate should succeed");
        second.expect("second (concurrent) paginate should succeed as a no-op");

        // Only one HTTP request was made, so we have exactly one item.
        assert_eq!(service.items().len(), 1);
        assert_eq!(service.items()[0].root_event.event_id, eid1);
        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: true }
        );
    }

    /// When the server returns an error, [`ThreadListService::paginate`] must
    /// propagate the error *and* reset the pagination state back to
    /// `Idle { end_reached: false }` so that the caller can retry.
    #[async_test]
    async fn test_pagination_error() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");

        server.mock_room_threads().error500().mock_once().mount().await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        // Pagination must surface the server error.
        service.paginate().await.expect_err("paginate should fail on a 500 response");

        // The state must be reset so the caller can retry; it must *not* be
        // stuck in `Loading`.
        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: false }
        );

        // No items should have been added.
        assert!(service.items().is_empty());
    }

    #[async_test]
    async fn test_live_reply_bumps_loaded_thread_and_keeps_newest_latest_event() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let older_root = event_id!("$older");
        let active_root = event_id!("$active");
        let reply_id = event_id!("$reply");

        server
            .mock_room_threads()
            .ok(
                vec![
                    f.text_msg("Older").event_id(older_root).into_raw(),
                    f.text_msg("Active").event_id(active_root).into_raw(),
                ],
                None,
            )
            .mock_once()
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);
        service.paginate().await.expect("initial page failed");

        let live_reply = f
            .text_msg("New reply")
            .server_ts(10)
            .in_thread(active_root, active_root)
            .event_id(reply_id)
            .into_raw_sync();
        let duplicate_reply = live_reply.clone();
        let bundled_reply = live_reply.clone().cast_unchecked();
        let active_root_with_summary = f
            .text_msg("Active")
            .event_id(active_root)
            .with_bundled_thread_summary(bundled_reply, 1, false)
            .into_raw();
        server
            .mock_room_threads()
            .ok(vec![active_root_with_summary], None)
            .mock_once()
            .mount()
            .await;
        server
            .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(live_reply))
            .await;
        sleep(Duration::from_millis(300)).await;

        let items = service.items();
        assert_eq!(items[0].root_event.event_id, active_root);
        assert_eq!(items[0].latest_event.as_ref().unwrap().event_id, reply_id);
        assert_eq!(items[0].num_replies, 1);

        server
            .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(duplicate_reply))
            .await;
        sleep(Duration::from_millis(100)).await;

        let backfill = f
            .text_msg("Old reply")
            .server_ts(5)
            .in_thread(active_root, active_root)
            .event_id(event_id!("$backfill"))
            .into_raw_sync();
        server
            .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(backfill))
            .await;
        sleep(Duration::from_millis(150)).await;

        let items = service.items();
        assert_eq!(items[0].latest_event.as_ref().unwrap().event_id, reply_id);
        // The older reply is still counted.
        assert_eq!(items[0].num_replies, 2);
        server.verify_and_reset().await;
    }

    #[async_test]
    async fn test_live_reply_inserts_unpaginated_thread() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let loaded_root = event_id!("$loaded");
        let unpaginated_root = event_id!("$unpaginated");
        let reply_id = event_id!("$reply");

        server
            .mock_room_threads()
            .ok(vec![f.text_msg("Loaded").event_id(loaded_root).into_raw()], None)
            .mock_once()
            .mount()
            .await;
        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);
        service.paginate().await.expect("initial page failed");

        let live_reply = f
            .text_msg("New reply")
            .server_ts(10)
            .in_thread(unpaginated_root, unpaginated_root)
            .event_id(reply_id)
            .into_raw_sync();
        let bundled_reply = live_reply.clone().cast_unchecked();
        let unpaginated_root_with_summary = f
            .text_msg("Unpaginated")
            .event_id(unpaginated_root)
            .with_bundled_thread_summary(bundled_reply, 1, false)
            .into_raw();
        server
            .mock_room_threads()
            .ok(vec![unpaginated_root_with_summary], None)
            .mock_once()
            .mount()
            .await;
        server
            .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(live_reply))
            .await;
        sleep(Duration::from_millis(300)).await;

        let items = service.items();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].root_event.event_id, unpaginated_root);
        assert_eq!(items[0].latest_event.as_ref().unwrap().event_id, reply_id);
        assert_eq!(items[0].num_replies, 1);
        server.verify_and_reset().await;
    }

    #[async_test]
    async fn test_thread_summary_inserts_thread_missing_from_server_list() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let f = EventFactory::new().room(room_id).sender(user_id!("@alice:b.c"));
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        // The server's thread list does not know the new thread yet.
        server.mock_room_threads().ok(vec![], None).mount().await;
        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);
        service.paginate().await.expect("initial page failed");

        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(
                        f.text_msg("Root").server_ts(1).event_id(root_id).into_raw_sync(),
                    )
                    .add_timeline_event(
                        f.text_msg("Reply")
                            .server_ts(2)
                            .in_thread(root_id, root_id)
                            .event_id(reply_id)
                            .into_raw_sync(),
                    ),
            )
            .await;
        sleep(Duration::from_millis(300)).await;

        let items = service.items();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].root_event.event_id, root_id);
        assert_eq!(items[0].latest_event.as_ref().unwrap().event_id, reply_id);
        assert_eq!(items[0].num_replies, 1);
    }

    #[async_test]
    async fn test_thread_summary_does_not_fill_an_unloaded_list() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let f = EventFactory::new().room(room_id).sender(user_id!("@alice:b.c"));
        let root_id = event_id!("$root");

        server.mock_room_threads().ok(vec![], None).mount().await;
        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(
                        f.text_msg("Root").server_ts(1).event_id(root_id).into_raw_sync(),
                    )
                    .add_timeline_event(
                        f.text_msg("Reply")
                            .server_ts(2)
                            .in_thread(root_id, root_id)
                            .event_id(event_id!("$reply"))
                            .into_raw_sync(),
                    ),
            )
            .await;
        sleep(Duration::from_millis(300)).await;

        // Consumers load the first page when the list is empty.
        assert!(service.items().is_empty());
    }

    #[async_test]
    async fn test_thread_summary_shows_edited_latest_reply() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let f = EventFactory::new().room(room_id).sender(user_id!("@alice:b.c"));
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");
        let edit_id = event_id!("$edit");

        server.mock_room_threads().ok(vec![], None).mount().await;
        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);
        service.paginate().await.expect("initial page failed");

        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(
                        f.text_msg("Root").server_ts(1).event_id(root_id).into_raw_sync(),
                    )
                    .add_timeline_event(
                        f.text_msg("Working")
                            .server_ts(2)
                            .in_thread(root_id, root_id)
                            .event_id(reply_id)
                            .into_raw_sync(),
                    ),
            )
            .await;
        sleep(Duration::from_millis(300)).await;

        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id).add_timeline_event(
                    f.text_msg("* Done")
                        .server_ts(3)
                        .edit(reply_id, MessageType::text_plain("Done").into())
                        .event_id(edit_id)
                        .into_raw_sync(),
                ),
            )
            .await;
        sleep(Duration::from_millis(300)).await;

        let items = service.items();
        assert_eq!(items.len(), 1);
        let latest = items[0].latest_event.as_ref().expect("should have latest_event");
        assert_eq!(latest.event_id, edit_id);
        assert_matches!(
            &latest.content,
            Some(TimelineItemContent::MsgLike(MsgLikeContent {
                kind: MsgLikeKind::Message(message),
                ..
            })) => assert_eq!(message.body(), "Done")
        );
    }

    #[async_test]
    async fn test_live_refresh_wins_over_concurrent_stale_page() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let root_id = event_id!("$root");
        let old_reply_id = event_id!("$old-reply");
        let reply_id = event_id!("$reply");
        let newest_reply_id = event_id!("$newest-reply");

        server
            .mock_room_threads()
            .ok(vec![f.text_msg("Root").event_id(root_id).into_raw()], Some("next".to_owned()))
            .mock_once()
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);
        service.paginate().await.expect("initial page failed");

        let old_reply = f
            .text_msg("Old reply")
            .server_ts(5)
            .in_thread(root_id, root_id)
            .event_id(old_reply_id)
            .into_raw_sync();
        let stale_root: Raw<AnyTimelineEvent> = f
            .text_msg("Root")
            .event_id(root_id)
            .with_bundled_thread_summary(old_reply.cast_unchecked(), 1, false)
            .into_raw();
        server
            .mock_room_threads()
            .match_from("next")
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "chunk": [stale_root], "next_batch": null }))
                    .set_delay(Duration::from_millis(400)),
            )
            .expect(1)
            .mount()
            .await;

        let live_reply = f
            .text_msg("Live reply")
            .server_ts(10)
            .in_thread(root_id, root_id)
            .event_id(reply_id)
            .into_raw_sync();
        let newest_reply = f
            .text_msg("Newest reply")
            .server_ts(20)
            .in_thread(root_id, root_id)
            .event_id(newest_reply_id)
            .into_raw_sync();
        let fresh_root = f
            .text_msg("Root")
            .event_id(root_id)
            .with_bundled_thread_summary(newest_reply.cast_unchecked(), 2, false)
            .into_raw();
        server.mock_room_threads().ok(vec![fresh_root], None).mock_once().mount().await;

        let paginate = service.paginate();
        let sync = async {
            sleep(Duration::from_millis(50)).await;
            server
                .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(live_reply))
                .await;
            sleep(Duration::from_millis(100)).await;
        };
        let (page_result, ()) = tokio::join!(paginate, sync);
        page_result.expect("pagination failed");

        let items = service.items();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].latest_event.as_ref().unwrap().event_id, newest_reply_id);
        assert_eq!(items[0].num_replies, 2);
        server.verify_and_reset().await;
    }

    #[async_test]
    async fn test_live_reply_batch_coalesces_refreshes() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let root_id = event_id!("$root");
        let first_reply_id = event_id!("$first-reply");
        let second_reply_id = event_id!("$second-reply");

        server
            .mock_room_threads()
            .ok(vec![f.text_msg("Root").event_id(root_id).into_raw()], None)
            .mock_once()
            .mount()
            .await;
        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);
        service.paginate().await.expect("initial page failed");

        let first_reply = f
            .text_msg("First reply")
            .server_ts(10)
            .in_thread(root_id, root_id)
            .event_id(first_reply_id)
            .into_raw_sync();
        let second_reply = f
            .text_msg("Second reply")
            .server_ts(11)
            .in_thread(root_id, root_id)
            .event_id(second_reply_id)
            .into_raw_sync();
        let refreshed_root = f
            .text_msg("Root")
            .event_id(root_id)
            .with_bundled_thread_summary(second_reply.clone().cast_unchecked(), 2, false)
            .into_raw();
        server.mock_room_threads().ok(vec![refreshed_root], None).mock_once().mount().await;
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room_id)
                    .add_timeline_event(first_reply)
                    .add_timeline_event(second_reply),
            )
            .await;
        sleep(Duration::from_millis(300)).await;

        let items = service.items();
        assert_eq!(items[0].latest_event.as_ref().unwrap().event_id, second_reply_id);
        assert_eq!(items[0].num_replies, 2);
        server.verify_and_reset().await;
    }

    #[async_test]
    async fn test_live_refresh_failure_retries_on_next_cache_update() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        server
            .mock_room_threads()
            .ok(vec![f.text_msg("Root").event_id(root_id).into_raw()], None)
            .mock_once()
            .mount()
            .await;
        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);
        service.paginate().await.expect("initial page failed");

        let live_reply = f
            .text_msg("New reply")
            .server_ts(10)
            .in_thread(root_id, root_id)
            .event_id(reply_id)
            .into_raw_sync();
        server.mock_room_threads().error500().mock_once().mount().await;
        let refreshed_root = f
            .text_msg("Root")
            .event_id(root_id)
            .with_bundled_thread_summary(live_reply.clone().cast_unchecked(), 1, false)
            .into_raw();
        server.mock_room_threads().ok(vec![refreshed_root], None).mock_once().mount().await;
        server
            .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(live_reply))
            .await;
        sleep(Duration::from_millis(150)).await;
        assert_eq!(service.items()[0].root_event.event_id, root_id);

        let unrelated_event =
            f.text_msg("Unrelated").server_ts(20).event_id(event_id!("$unrelated")).into_raw_sync();
        server
            .sync_room(&client, JoinedRoomBuilder::new(room_id).add_timeline_event(unrelated_event))
            .await;
        sleep(Duration::from_millis(300)).await;

        let items = service.items();
        assert_eq!(items[0].latest_event.as_ref().unwrap().event_id, reply_id);
        assert_eq!(items[0].num_replies, 1);
        server.verify_and_reset().await;
    }

    #[async_test]
    async fn test_reset() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let eid1 = event_id!("$1");

        server
            .mock_room_threads()
            .ok(vec![f.text_msg("Thread root").event_id(eid1).into_raw()], None)
            .expect(2)
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        service.paginate().await.expect("first paginate failed");
        assert_eq!(service.items().len(), 1);
        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: true }
        );

        service.reset().await;
        assert!(service.items().is_empty());
        assert_eq!(
            service.pagination_state(),
            ThreadListPaginationState::Idle { end_reached: false }
        );

        service.paginate().await.expect("paginate after reset failed");
        assert_eq!(service.items().len(), 1);
    }

    #[async_test]
    async fn test_pagination_state_subscriber() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let eid1 = event_id!("$1");

        server
            .mock_room_threads()
            .ok(
                vec![f.text_msg("Thread root").event_id(eid1).into_raw()],
                Some("next_token".to_owned()),
            )
            .mock_once()
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        let subscriber = service.subscribe_to_pagination_state_updates();
        let mut subscriber = pin!(subscriber);

        assert_pending!(subscriber);

        service.paginate().await.expect("paginate failed");

        assert_next_matches!(subscriber, ThreadListPaginationState::Idle { end_reached: false });
    }

    #[async_test]
    async fn test_paginated_items_have_num_replies_zero_without_summary() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let eid1 = event_id!("$1");

        // A thread root without bundled thread summary.
        server
            .mock_room_threads()
            .ok(vec![f.text_msg("Thread root").event_id(eid1).into_raw()], None)
            .mock_once()
            .mount()
            .await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        service.paginate().await.expect("paginate failed");

        let items = service.items();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].num_replies, 0);
        assert!(items[0].latest_event.is_none());
    }

    #[async_test]
    async fn test_paginated_items_have_num_replies_from_bundled_summary() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        // Build a reply event to use as the bundled latest event.
        // `with_bundled_thread_summary` expects `Raw<AnySyncMessageLikeEvent>`,
        // so we cast from the more general `Raw<AnySyncTimelineEvent>`.
        let reply_event =
            f.text_msg("Reply in thread").event_id(reply_id).into_raw_sync().cast_unchecked();

        // Build a thread root with a bundled thread summary (3 replies).
        let thread_root = f
            .text_msg("Thread root")
            .event_id(root_id)
            .with_bundled_thread_summary(reply_event, 3, false)
            .into_raw();

        server.mock_room_threads().ok(vec![thread_root], None).mock_once().mount().await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        service.paginate().await.expect("paginate failed");

        let items = service.items();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].root_event.event_id, root_id);
        assert_eq!(items[0].num_replies, 3);

        // The latest event should be populated from the bundled summary.
        let latest = items[0].latest_event.as_ref().expect("should have latest_event");
        assert_eq!(latest.event_id, reply_id);
        assert_eq!(latest.sender.as_str(), sender_id.as_str());
    }

    #[async_test]
    async fn test_redacted_root_with_encrypted_latest_event() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let root_id = event_id!("$root");
        let latest_id = event_id!("$latest");

        // The bundled latest reply is encrypted (E2EE room).
        let encrypted_latest = f
            .event(RoomEncryptedEventContent::new(
                EncryptedEventScheme::MegolmV1AesSha2(
                    MegolmV1AesSha2ContentInit {
                        ciphertext: "ciphertext".to_owned(),
                        sender_key: "sender-key".to_owned(),
                        device_id: "device-id".to_owned().into(),
                        session_id: "session-id".to_owned(),
                    }
                    .into(),
                ),
                None,
            ))
            .event_id(latest_id)
            .into_raw_sync()
            .cast_unchecked();

        // Redacted thread root, still carrying a bundled thread summary whose
        // latest event is still encrypted.
        let thread_root = f
            .redacted(sender_id, RedactedRoomMessageEventContent::new())
            .event_id(root_id)
            .with_bundled_thread_summary(encrypted_latest, 3, false)
            .into_raw();

        server.mock_room_threads().ok(vec![thread_root], None).mock_once().mount().await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        service.paginate().await.expect("paginate failed");

        let items = service.items();
        assert_eq!(items.len(), 1);

        // The latest event is still encrypted: it must be surfaced as a UTD,
        // not as an unsupported/other event.
        let latest = items[0].latest_event.as_ref().expect("should have latest_event");
        assert_matches!(
            latest.content,
            Some(TimelineItemContent::MsgLike(MsgLikeContent {
                kind: MsgLikeKind::UnableToDecrypt(_),
                ..
            }))
        );
    }

    #[async_test]
    async fn test_redacted_root_still_listed_with_summary() {
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let sender_id = user_id!("@alice:b.c");
        let f = EventFactory::new().room(room_id).sender(sender_id);
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        let reply_event =
            f.text_msg("Reply in thread").event_id(reply_id).into_raw_sync().cast_unchecked();

        // Redacted thread root, still carrying a bundled thread summary.
        let thread_root = f
            .redacted(sender_id, RedactedRoomMessageEventContent::new())
            .event_id(root_id)
            .with_bundled_thread_summary(reply_event, 3, false)
            .into_raw();

        server.mock_room_threads().ok(vec![thread_root], None).mock_once().mount().await;

        let room = server.sync_joined_room(&client, room_id).await;
        let service = ThreadListService::new(room);

        service.paginate().await.expect("paginate failed");

        let items = service.items();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].root_event.event_id, root_id);
        assert_eq!(items[0].num_replies, 3);

        // The redacted root is surfaced as a redacted message.
        assert!(matches!(
            items[0].root_event.content,
            Some(TimelineItemContent::MsgLike(MsgLikeContent { kind: MsgLikeKind::Redacted, .. }))
        ));

        // The plaintext latest reply is surfaced as a regular message.
        let latest = items[0].latest_event.as_ref().expect("should have latest_event");
        assert_eq!(latest.event_id, reply_id);
        assert!(matches!(
            latest.content,
            Some(TimelineItemContent::MsgLike(MsgLikeContent {
                kind: MsgLikeKind::Message(_),
                ..
            }))
        ));
    }

    /// Builds a [`ThreadListService`] and makes the room known to the client
    /// by performing a sync.
    async fn make_service(server: &MatrixMockServer) -> ThreadListService {
        let client = server.client_builder().build().await;
        let room_id = room_id!("!a:b.c");
        let room = server.sync_joined_room(&client, room_id).await;
        ThreadListService::new(room)
    }
}
