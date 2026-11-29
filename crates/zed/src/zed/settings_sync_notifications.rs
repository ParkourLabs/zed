use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use fs::Fs;
use gpui::{
    Action as _, App, AppContext as _, Context, DismissEvent, Entity, Global, Task, Window,
};
use settings_sync::{Conflict, PauseReason, SettingsSyncEngine, SettingsSyncEvent, SyncActivity};
use ui::{Label, prelude::*};
use workspace::Workspace;
use workspace::notifications::{
    Notification, NotificationId, dismiss_app_notification, show_app_notification,
    simple_message_notification::MessageNotification,
};

use super::migrate::enqueue_settings_migration;
use super::settings_sync_ui::{self, format_conflict, show_operation_failure};

pub fn init(cx: &mut App) {
    let Some(engine) = settings_sync::engine(cx) else {
        return;
    };
    settings_sync_ui::init(cx);
    if let Some(tracker) = try_tracker_mut(cx) {
        tracker.active_conflicts = None;
        for (_, previous_id) in tracker.active_ids.drain().collect::<Vec<_>>() {
            dismiss_app_notification(&previous_id, cx);
        }
    }
    cx.set_global(SettingsSyncNotificationsTracker::default());
    cx.observe(&engine, |engine, cx| {
        let (dismissals, current_conflicts) = {
            let engine = engine.read(cx);
            (
                [
                    (
                        engine.pending_decision().is_none(),
                        NotificationSlot::Decision,
                    ),
                    (
                        engine.activity(cx) != SyncActivity::Off,
                        NotificationSlot::Erased,
                    ),
                    (
                        engine.status().last_error.is_none() || engine.paused(),
                        NotificationSlot::Failed,
                    ),
                    (
                        !engine.update_required_notified(),
                        NotificationSlot::UpdateRequired,
                    ),
                    (
                        !engine.migration_required_notified(),
                        NotificationSlot::MigrationRequired,
                    ),
                    (!engine.paused(), NotificationSlot::Paused),
                ],
                engine.recent_conflicts().map(|batch| {
                    (
                        batch.account_id,
                        batch.group_id.clone(),
                        batch.conflicts.clone(),
                    )
                }),
            )
        };
        for (cause_is_gone, slot) in dismissals {
            if cause_is_gone {
                dismiss_notification_slot(slot, cx);
            }
        }
        match current_conflicts {
            None => {
                if let Some(tracker) = try_tracker_mut(cx) {
                    tracker.active_conflicts = None;
                }
                dismiss_notification_slot(NotificationSlot::Conflicts, cx);
            }
            Some((account_id, group_id, conflicts)) => {
                let needs_refresh = cx
                    .try_global::<SettingsSyncNotificationsTracker>()
                    .and_then(|tracker| tracker.active_conflicts.as_ref())
                    .is_some_and(|active| !active.matches(account_id, &group_id, &conflicts));
                if needs_refresh {
                    show_conflicts_notification(&engine, cx);
                }
            }
        }
    })
    .detach();
    cx.subscribe(&engine, move |engine, event, cx| match event {
        SettingsSyncEvent::ConflictsResolved => {
            let already_active = engine.read(cx).recent_conflicts().is_some_and(|batch| {
                cx.try_global::<SettingsSyncNotificationsTracker>()
                    .and_then(|tracker| tracker.active_conflicts.as_ref())
                    .is_some_and(|active| {
                        active.matches(batch.account_id, &batch.group_id, &batch.conflicts)
                    })
            });
            if !already_active {
                show_conflicts_notification(&engine, cx);
            }
        }
        SettingsSyncEvent::SyncFailed => {
            show_episodic_notification::<SettingsSyncFailedNotification, _>(
                NotificationSlot::Failed,
                cx,
                |cx| {
                    cx.new(|cx| {
                        MessageNotification::new_from_builder(cx, |_, cx| {
                            let error = settings_sync::engine(cx)
                                .and_then(|engine| engine.read(cx).status().last_error.clone())
                                .unwrap_or_default();
                            let text = format!("Settings sync failed: {error}");
                            div()
                                .debug_selector(|| text.clone())
                                .child(Label::new(text))
                                .into_any_element()
                        })
                        .show_suppress_button(false)
                        .primary_message("Retry")
                        .primary_on_click(|_, cx| retry_engine(cx))
                        .secondary_message("Open Status")
                        .secondary_on_click(open_status)
                    })
                },
            );
        }
        SettingsSyncEvent::Paused(reason) => {
            let reason = *reason;
            show_episodic_notification::<SettingsSyncPausedNotification, _>(
                NotificationSlot::Paused,
                cx,
                move |cx| {
                    cx.new(|cx| match reason {
                        PauseReason::UnverifiableApply => selector_notification(
                            "Settings sync is paused: synced changes could not be applied safely \
                             to settings.json, for example because it has duplicate keys. Fix the \
                             file to resume.",
                            cx,
                        )
                        .primary_message("Open Settings")
                        .primary_on_click(|window, cx| {
                            window.dispatch_action(zed_actions::OpenSettingsFile.boxed_clone(), cx);
                        }),
                        PauseReason::RepeatedConflicts => selector_notification(
                            "Settings sync is paused after repeated remote changes. Retry when ready.",
                            cx,
                        )
                        .primary_message("Retry")
                        .primary_on_click(|_, cx| retry_engine(cx))
                        .secondary_message("Open Status")
                        .secondary_on_click(open_status),
                        PauseReason::PendingPushLimit => selector_notification(
                            "Settings sync is paused because too many prior uploads are still \
                             unresolved. Retry when ready, or reset and reconcile to compare \
                             local and cloud settings.",
                            cx,
                        )
                        .primary_message("Retry")
                        .primary_on_click(|_, cx| retry_engine(cx))
                        .secondary_message("Reset & Reconcile")
                        .secondary_on_click(|_, cx| {
                            if let Some(engine) = settings_sync::engine(cx) {
                                let task = engine.update(cx, |engine, cx| {
                                    engine.reset_pending_pushes_and_reconcile(cx)
                                });
                                detach_and_show_failure(task, cx);
                            }
                        }),
                    })
                },
            );
        }
        SettingsSyncEvent::UpdateRequired => {
            show_episodic_notification::<SettingsSyncUpdateRequiredNotification, _>(
                NotificationSlot::UpdateRequired,
                cx,
                |cx| {
                    cx.new(|cx| {
                        MessageNotification::new(
                            "Settings sync stopped: a newer version of Zed saved the synced \
                             settings. Update Zed to keep syncing.",
                            cx,
                        )
                        .show_suppress_button(false)
                        .primary_message("Check for Updates")
                        .primary_on_click(|window, cx| {
                            window.dispatch_action(auto_update::Check.boxed_clone(), cx);
                        })
                    })
                },
            );
        }
        SettingsSyncEvent::MigrationRequired => {
            show_episodic_notification::<SettingsSyncMigrationRequiredNotification, _>(
                NotificationSlot::MigrationRequired,
                cx,
                |cx| {
                    cx.new(|cx| {
                        MessageNotification::new(
                            "Settings sync stopped: settings.json uses deprecated settings. \
                             Update it to keep syncing; a backup is saved first.",
                            cx,
                        )
                        .show_suppress_button(false)
                        .primary_message("Backup and Update")
                        .primary_on_click(|_, cx| migrate_settings_file(cx))
                        .secondary_message("Open Settings")
                        .secondary_on_click(|window, cx| {
                            window.dispatch_action(zed_actions::OpenSettingsFile.boxed_clone(), cx);
                        })
                    })
                },
            );
        }
        SettingsSyncEvent::DecisionRequired => {
            settings_sync_ui::open_decision_modal(engine, cx.active_window(), cx);
        }
        SettingsSyncEvent::Erased => {
            show_episodic_notification::<SettingsSyncErasedNotification, _>(
                NotificationSlot::Erased,
                cx,
                |cx| {
                    cx.new(|cx| {
                        MessageNotification::new(
                            "Cloud copy erased; settings sync is now off on this device",
                            cx,
                        )
                        .show_suppress_button(false)
                    })
                },
            );
        }
    })
    .detach();
}

pub(super) struct SettingsSyncPausedNotification;
pub(super) struct SettingsSyncErasedNotification;
pub(super) struct SettingsSyncConflictsNotification;
pub(super) struct SettingsSyncFailedNotification;
pub(super) struct SettingsSyncMigrationRequiredNotification;
pub(super) struct SettingsSyncUpdateRequiredNotification;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum NotificationSlot {
    Decision,
    Erased,
    Failed,
    UpdateRequired,
    MigrationRequired,
    Paused,
    OperationFailed,
    Conflicts,
}

pub(super) fn show_episodic_notification<T: 'static, V: Notification + 'static>(
    slot: NotificationSlot,
    cx: &mut App,
    build: impl Fn(&mut Context<Workspace>) -> Entity<V> + 'static + Send + Sync,
) -> NotificationId {
    let id = next_notification_id::<T>();
    if let Some(previous_id) = cx
        .default_global::<SettingsSyncNotificationsTracker>()
        .active_ids
        .insert(slot, id.clone())
    {
        dismiss_app_notification(&previous_id, cx);
    }
    show_app_notification(id.clone(), cx, build);
    id
}

pub(super) fn dismiss_notification_slot(slot: NotificationSlot, cx: &mut App) {
    if let Some(id) = try_tracker_mut(cx).and_then(|tracker| tracker.active_ids.remove(&slot)) {
        dismiss_app_notification(&id, cx);
    }
}

pub(super) fn migrate_settings_file(cx: &mut App) {
    let migration = enqueue_settings_migration(<dyn Fs>::global(cx), cx);
    let task = cx.spawn(async move |cx| {
        let result = migration.await;
        if result.is_err() {
            cx.update(retry_engine);
        }
        result
    });
    detach_and_show_failure(task, cx);
}

static NEXT_NOTIFICATION_EPISODE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct SettingsSyncNotificationsTracker {
    active_ids: HashMap<NotificationSlot, NotificationId>,
    active_conflicts: Option<ActiveConflictsNotification>,
}

impl Global for SettingsSyncNotificationsTracker {}

struct ActiveConflictsNotification {
    id: NotificationId,
    account_id: u32,
    group_id: String,
    conflicts: Vec<Conflict>,
}

impl ActiveConflictsNotification {
    fn matches(&self, account_id: u32, group_id: &str, conflicts: &[Conflict]) -> bool {
        self.account_id == account_id && self.group_id == group_id && self.conflicts == conflicts
    }
}

fn clear_active_conflicts_notification(notification_id: &NotificationId, cx: &mut App) -> bool {
    let Some(tracker) = try_tracker_mut(cx) else {
        return false;
    };
    let cleared = tracker
        .active_conflicts
        .as_ref()
        .is_some_and(|active| active.id == *notification_id);
    if cleared {
        tracker.active_conflicts = None;
        if tracker.active_ids.get(&NotificationSlot::Conflicts) == Some(notification_id) {
            tracker.active_ids.remove(&NotificationSlot::Conflicts);
        }
    }
    cleared
}

fn try_tracker_mut(cx: &mut App) -> Option<&mut SettingsSyncNotificationsTracker> {
    cx.has_global::<SettingsSyncNotificationsTracker>()
        .then(|| cx.global_mut::<SettingsSyncNotificationsTracker>())
}

fn next_notification_id<T: 'static>() -> NotificationId {
    let episode_id = NEXT_NOTIFICATION_EPISODE_ID.fetch_add(1, Ordering::Relaxed);
    let id = NotificationId::composite::<T>(episode_id);
    #[cfg(test)]
    tests::record_issued_notification_id(id.clone());
    id
}

fn retry_engine(cx: &mut App) {
    if let Some(engine) = settings_sync::engine(cx) {
        engine.update(cx, |engine, cx| engine.retry(cx));
    }
}

fn open_status(window: &mut Window, cx: &mut Context<MessageNotification>) {
    window.dispatch_action(settings_sync_ui::OpenStatus.boxed_clone(), cx);
}

fn selector_notification(
    text: impl Into<SharedString>,
    cx: &mut Context<MessageNotification>,
) -> MessageNotification {
    let text = text.into();
    MessageNotification::new_from_builder(cx, move |_, _| {
        let text = text.clone();
        div()
            .debug_selector({
                let text = text.clone();
                move || String::from(text.as_ref())
            })
            .child(Label::new(text))
            .into_any_element()
    })
    .show_suppress_button(false)
}

fn show_conflicts_notification(engine: &Entity<SettingsSyncEngine>, cx: &mut App) {
    let Some(batch) = engine.read(cx).recent_conflicts() else {
        return;
    };
    let message = conflicts_message(&batch.conflicts);
    let single_conflict = batch.conflicts.len() == 1;
    let paths = batch
        .conflicts
        .iter()
        .map(|conflict| conflict.path.clone())
        .collect::<Vec<_>>();
    let account_id = batch.account_id;
    let group_id = batch.group_id.clone();
    let conflicts = batch.conflicts.clone();
    let engine = engine.downgrade();
    let notification_id = next_notification_id::<SettingsSyncConflictsNotification>();
    let previous_id = {
        let tracker = cx.default_global::<SettingsSyncNotificationsTracker>();
        tracker.active_conflicts = Some(ActiveConflictsNotification {
            id: notification_id.clone(),
            account_id,
            group_id,
            conflicts,
        });
        tracker
            .active_ids
            .insert(NotificationSlot::Conflicts, notification_id.clone())
    };
    if let Some(previous_id) = previous_id {
        dismiss_app_notification(&previous_id, cx);
    }
    show_app_notification(notification_id.clone(), cx, move |cx| {
        let paths = paths.clone();
        let engine = engine.clone();
        let message = message.clone();
        let notification_id = notification_id.clone();
        let workspace = cx.entity().downgrade();
        let notification = cx.new(|cx| {
            cx.on_release({
                let notification_id = notification_id.clone();
                move |_, cx| {
                    if workspace.upgrade().is_some()
                        && clear_active_conflicts_notification(&notification_id, cx)
                    {
                        dismiss_app_notification(&notification_id, cx);
                    }
                }
            })
            .detach();
            let notification = selector_notification(message, cx);
            let use_mine = move |_: &mut Window, cx: &mut Context<MessageNotification>| {
                if let Some(engine) = engine.upgrade() {
                    let task = engine.update(cx, |engine, cx| engine.revert_conflicts(&paths, cx));
                    detach_and_show_failure(task, cx);
                }
            };
            if single_conflict {
                notification
                    .primary_message("Use Mine")
                    .primary_on_click(use_mine)
            } else {
                notification
                    .primary_message("Review")
                    .primary_on_click(open_status)
                    .secondary_message("Use Mine for All")
                    .secondary_on_click(use_mine)
            }
        });
        cx.subscribe(&notification, move |_, _, _: &DismissEvent, cx| {
            clear_active_conflicts_notification(&notification_id, cx);
        })
        .detach();
        notification
    });
}

fn conflicts_message(conflicts: &[Conflict]) -> String {
    let [conflict] = conflicts else {
        let count = conflicts.len();
        return format!("Settings sync kept the cloud values for {count} conflicting settings");
    };
    let path = &conflict.path;
    let summary = format_conflict(conflict);
    format!("Settings sync conflict at {path}: {summary}")
}

fn detach_and_show_failure(task: Task<Result<()>>, cx: &mut App) {
    cx.spawn(async move |cx| {
        if let Err(error) = task.await {
            cx.update(|cx| show_operation_failure(&error, cx));
        }
    })
    .detach();
}

#[cfg(test)]
pub(super) mod tests {
    use std::any::TypeId;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use cloud_api_client::SyncedSettings;
    use feature_flags::FeatureFlagAppExt as _;
    use fs::FakeFs;
    use gpui::{Focusable as _, TestAppContext, UpdateGlobal as _, VisualTestContext};
    use http_client::StatusCode;
    use parking_lot::{Mutex, MutexGuard};
    use project::Project;
    use semver::Version;
    use serde_json::json;
    use settings::SettingsStore;
    use settings_sync::{
        FakeSettingsSyncServer, PauseReason, SettingsSyncEngine, SyncActivity, set_sync_enabled,
    };
    use workspace::{
        AppState, ClearAllNotifications, MultiWorkspace, SuppressNotification, Workspace,
    };

    use super::*;
    use crate::zed::settings_sync_ui::SettingsSyncOperationFailedNotification;

    static PROCESS_WIDE_APP_NOTIFICATIONS: Mutex<()> = Mutex::new(());
    static ISSUED_NOTIFICATION_IDS: Mutex<Vec<NotificationId>> = Mutex::new(Vec::new());

    thread_local! {
        static ONE_TEST_AT_A_TIME: MutexGuard<'static, ()> = PROCESS_WIDE_APP_NOTIFICATIONS.lock();
    }

    #[gpui::test]
    async fn test_paused_and_erased_notifications_dismiss_with_their_cause(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&engine, cx).await;

        bump_remote_doc(&server, json!({ "tab_size": 8 }), 0);
        fs.atomic_write(
            paths::settings_file().clone(),
            String::from(
                r#"{ "settings_sync": { "enabled": true }, "tab_size": 2, "tab_size": 5 }"#,
            ),
        )
        .await
        .unwrap();
        settle(cx);
        assert_eq!(
            (
                has_notification::<SettingsSyncPausedNotification>(&workspace, cx),
                has_notification::<SettingsSyncErasedNotification>(&workspace, cx),
            ),
            (true, false)
        );

        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 2 }),
        )
        .await;
        settle(cx);
        assert!(!has_notification::<SettingsSyncPausedNotification>(
            &workspace, cx
        ));

        let account_id = engine.read_with(cx, |engine, _| engine.account_id().unwrap());
        engine
            .update(cx, |engine, cx| {
                engine.erase_cloud_data(
                    cloud_api_client::SyncedSettingsErasureScope::Account,
                    account_id,
                    None,
                    None,
                    cx,
                )
            })
            .await
            .unwrap();
        settle(cx);
        assert!(has_notification::<SettingsSyncErasedNotification>(
            &workspace, cx
        ));

        turn_sync_on(cx).await;
        assert!(!has_notification::<SettingsSyncErasedNotification>(
            &workspace, cx
        ));
    }

    #[gpui::test]
    async fn test_failure_update_required_and_migration_required_notifications_lifecycle(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&engine, cx).await;

        server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 2 }),
        )
        .await;
        settle(cx);
        assert!(has_notification::<SettingsSyncFailedNotification>(
            &workspace, cx
        ));

        server.set_fetch_failure(None);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        assert!(!has_notification::<SettingsSyncFailedNotification>(
            &workspace, cx
        ));

        bump_remote_doc(&server, server.doc().unwrap().doc, 1);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        assert!(has_notification::<SettingsSyncUpdateRequiredNotification>(
            &workspace, cx
        ));

        bump_remote_doc(&server, server.doc().unwrap().doc, -1);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 4 }),
        )
        .await;
        settle(cx);
        assert!(!has_notification::<SettingsSyncUpdateRequiredNotification>(
            &workspace, cx
        ));

        let legacy_settings = legacy_excluded_settings();
        write_settings(&fs, legacy_settings.clone()).await;
        settle(cx);
        assert!(has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx));

        cx.update(|_, cx| {
            dismiss_notification_slot(NotificationSlot::MigrationRequired, cx);
            migrate_settings_file(cx);
        });
        settle(cx);
        let legacy_text = fs.load(paths::settings_file()).await.unwrap();
        let refusal = settings_sync::ensure_migration_keeps_exclusions(
            &legacy_text,
            &migrator::migrate_settings(&legacy_text).unwrap().unwrap(),
        )
        .unwrap_err();
        assert_eq!(
            (
                has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx),
                copyable_messages(&workspace, cx),
                read_settings(&fs).await == legacy_settings,
            ),
            (
                true,
                vec![SharedString::from(format!("Settings sync: {refusal}"))],
                true
            )
        );

        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 6 }),
        )
        .await;
        settle(cx);
        assert!(!has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx));
    }

    #[gpui::test]
    async fn test_partial_conflict_revert_refreshes_unless_explicitly_dismissed(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&engine, cx).await;

        bump_remote_doc(&server, json!({ "buffer_font_size": 18, "tab_size": 8 }), 0);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "buffer_font_size": 12, "tab_size": 2 }),
        )
        .await;
        settle(cx);
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert!(
            cx.debug_bounds("Settings sync kept the cloud values for 2 conflicting settings")
                .is_some()
        );

        assert_eq!(conflict_count(&engine, cx), 2);
        revert_first_conflict(&engine, cx).await;
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert_eq!(
            (
                cx.debug_bounds("Settings sync kept the cloud values for 2 conflicting settings")
                    .is_some(),
                cx.debug_bounds("Settings sync conflict at /tab_size: kept 8; yours was 2")
                    .is_some(),
            ),
            (false, true)
        );

        revert_first_conflict(&engine, cx).await;
        assert!(!has_notification::<SettingsSyncConflictsNotification>(
            &workspace, cx
        ));

        bump_remote_doc(&server, json!({ "buffer_font_size": 20, "tab_size": 6 }), 0);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "buffer_font_size": 14, "tab_size": 4 }),
        )
        .await;
        settle(cx);
        let notification = workspace.read_with(cx, |workspace, _| {
            workspace
                .notification_views()
                .into_iter()
                .find_map(|view| view.downcast::<MessageNotification>().ok())
                .unwrap()
        });
        notification.update(cx, |notification, cx| notification.dismiss(cx));
        settle(cx);
        assert!(!has_notification::<SettingsSyncConflictsNotification>(
            &workspace, cx
        ));

        revert_first_conflict(&engine, cx).await;
        assert!(!has_notification::<SettingsSyncConflictsNotification>(
            &workspace, cx
        ));
    }

    #[gpui::test]
    async fn test_conflict_toast_dismissed_via_cancel_suppress_or_clear_does_not_resurrect(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&engine, cx).await;

        let dismiss_actions = [
            menu::Cancel.boxed_clone(),
            SuppressNotification.boxed_clone(),
            ClearAllNotifications.boxed_clone(),
        ];
        for (index, action) in dismiss_actions.into_iter().enumerate() {
            let offset = index as i64 * 2;
            bump_remote_doc(
                &server,
                json!({ "buffer_font_size": 18 + offset, "tab_size": 8 + offset }),
                0,
            );
            write_settings(
                &fs,
                json!({
                    "settings_sync": { "enabled": true },
                    "buffer_font_size": 12 + offset,
                    "tab_size": 2 + offset,
                }),
            )
            .await;
            settle(cx);
            assert_eq!(
                (
                    conflict_count(&engine, cx),
                    has_notification::<SettingsSyncConflictsNotification>(&workspace, cx),
                ),
                (2, true)
            );

            dispatch_workspace_action(&workspace, action, cx);
            assert!(!has_notification::<SettingsSyncConflictsNotification>(
                &workspace, cx
            ));

            revert_first_conflict(&engine, cx).await;
            assert_eq!(
                (
                    conflict_count(&engine, cx),
                    has_notification::<SettingsSyncConflictsNotification>(&workspace, cx),
                ),
                (1, false)
            );

            revert_first_conflict(&engine, cx).await;
            assert!(!has_notification::<SettingsSyncConflictsNotification>(
                &workspace, cx
            ));
        }
    }

    #[gpui::test]
    async fn test_closing_last_workspace_preserves_conflict_toast_refresh_after_reopen(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let mut first_cx = cx.clone();
        let (first_workspace, first_visual_cx) = add_workspace(&fs, &mut first_cx).await;
        enable_and_consent(&engine, first_visual_cx).await;

        bump_remote_doc(&server, json!({ "buffer_font_size": 18, "tab_size": 8 }), 0);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "buffer_font_size": 12, "tab_size": 2 }),
        )
        .await;
        settle(first_visual_cx);
        assert!(has_notification::<SettingsSyncConflictsNotification>(
            &first_workspace,
            first_visual_cx
        ));

        drop(first_workspace);
        first_visual_cx.update(|window, _| window.remove_window());
        drop(first_cx);
        settle(cx);
        assert!(cx.windows().is_empty());
        assert!(cx.update(|cx| {
            cx.global::<SettingsSyncNotificationsTracker>()
                .active_conflicts
                .is_some()
        }));

        let (reopened_workspace, reopened_cx) = add_workspace(&fs, cx).await;
        settle(reopened_cx);
        reopened_cx.update(|window, cx| window.draw(cx).clear(cx));
        assert_eq!(
            (
                has_notification::<SettingsSyncConflictsNotification>(
                    &reopened_workspace,
                    reopened_cx
                ),
                reopened_cx
                    .debug_bounds("Settings sync kept the cloud values for 2 conflicting settings")
                    .is_some(),
            ),
            (true, true)
        );

        revert_first_conflict(&engine, reopened_cx).await;
        reopened_cx.update(|window, cx| window.draw(cx).clear(cx));
        assert_eq!(
            (
                reopened_cx
                    .debug_bounds("Settings sync kept the cloud values for 2 conflicting settings")
                    .is_some(),
                reopened_cx
                    .debug_bounds("Settings sync conflict at /tab_size: kept 8; yours was 2")
                    .is_some(),
            ),
            (false, true)
        );

        revert_first_conflict(&engine, reopened_cx).await;
        assert!(!has_notification::<SettingsSyncConflictsNotification>(
            &reopened_workspace,
            reopened_cx
        ));
    }

    #[gpui::test]
    async fn test_conflict_toast_suppress_or_clear_dismisses_across_workspaces_and_stays_dismissed(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let mut first_cx = cx.clone();
        let (first_workspace, first_visual_cx) = add_workspace(&fs, &mut first_cx).await;
        let mut second_cx = cx.clone();
        let (second_workspace, second_visual_cx) = add_workspace(&fs, &mut second_cx).await;
        enable_and_consent(&engine, first_visual_cx).await;

        let dismiss_actions = [
            SuppressNotification.boxed_clone(),
            ClearAllNotifications.boxed_clone(),
        ];
        for (index, action) in dismiss_actions.into_iter().enumerate() {
            let offset = index as i64 * 2;
            bump_remote_doc(
                &server,
                json!({ "buffer_font_size": 18 + offset, "tab_size": 8 + offset }),
                0,
            );
            write_settings(
                &fs,
                json!({
                    "settings_sync": { "enabled": true },
                    "buffer_font_size": 12 + offset,
                    "tab_size": 2 + offset,
                }),
            )
            .await;
            settle(first_visual_cx);
            assert_eq!(
                (
                    conflict_count(&engine, first_visual_cx),
                    has_notification::<SettingsSyncConflictsNotification>(
                        &first_workspace,
                        first_visual_cx
                    ),
                    has_notification::<SettingsSyncConflictsNotification>(
                        &second_workspace,
                        second_visual_cx
                    ),
                ),
                (2, true, true)
            );

            dispatch_workspace_action(&first_workspace, action, first_visual_cx);
            assert_eq!(
                (
                    has_notification::<SettingsSyncConflictsNotification>(
                        &first_workspace,
                        first_visual_cx
                    ),
                    has_notification::<SettingsSyncConflictsNotification>(
                        &second_workspace,
                        second_visual_cx
                    ),
                ),
                (false, false)
            );

            revert_first_conflict(&engine, first_visual_cx).await;
            assert_eq!(
                (
                    conflict_count(&engine, first_visual_cx),
                    has_notification::<SettingsSyncConflictsNotification>(
                        &first_workspace,
                        first_visual_cx
                    ),
                    has_notification::<SettingsSyncConflictsNotification>(
                        &second_workspace,
                        second_visual_cx
                    ),
                ),
                (1, false, false)
            );

            revert_first_conflict(&engine, first_visual_cx).await;
        }
    }

    #[gpui::test]
    async fn test_conflict_toast_suppress_or_clear_does_not_reappear_in_newly_opened_workspace(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let mut first_cx = cx.clone();
        let (first_workspace, first_visual_cx) = add_workspace(&fs, &mut first_cx).await;
        enable_and_consent(&engine, first_visual_cx).await;

        let dismiss_actions = [
            SuppressNotification.boxed_clone(),
            ClearAllNotifications.boxed_clone(),
        ];
        for (index, action) in dismiss_actions.into_iter().enumerate() {
            let offset = index as i64 * 2;
            bump_remote_doc(
                &server,
                json!({ "buffer_font_size": 18 + offset, "tab_size": 8 + offset }),
                0,
            );
            write_settings(
                &fs,
                json!({
                    "settings_sync": { "enabled": true },
                    "buffer_font_size": 12 + offset,
                    "tab_size": 2 + offset,
                }),
            )
            .await;
            settle(first_visual_cx);
            assert_eq!(
                (
                    conflict_count(&engine, first_visual_cx),
                    has_notification::<SettingsSyncConflictsNotification>(
                        &first_workspace,
                        first_visual_cx
                    ),
                ),
                (2, true)
            );

            dispatch_workspace_action(&first_workspace, action, first_visual_cx);
            assert!(!has_notification::<SettingsSyncConflictsNotification>(
                &first_workspace,
                first_visual_cx
            ));

            let mut second_cx = cx.clone();
            let (second_workspace, second_visual_cx) = add_workspace(&fs, &mut second_cx).await;
            settle(second_visual_cx);
            assert!(!has_notification::<SettingsSyncConflictsNotification>(
                &second_workspace,
                second_visual_cx
            ));

            drop(second_workspace);
            second_visual_cx.update(|window, _| window.remove_window());
            drop(second_cx);
            settle(first_visual_cx);

            revert_first_conflict(&engine, first_visual_cx).await;
            revert_first_conflict(&engine, first_visual_cx).await;
        }
    }

    #[gpui::test]
    async fn test_canceled_conflict_toast_does_not_resurrect_after_closing_last_workspace_and_remote_shrink(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let mut first_cx = cx.clone();
        let (first_workspace, first_visual_cx) = add_workspace(&fs, &mut first_cx).await;
        enable_and_consent(&engine, first_visual_cx).await;

        bump_remote_doc(&server, json!({ "buffer_font_size": 18, "tab_size": 8 }), 0);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "buffer_font_size": 12, "tab_size": 2 }),
        )
        .await;
        settle(first_visual_cx);
        assert_eq!(
            (
                conflict_count(&engine, first_visual_cx),
                has_notification::<SettingsSyncConflictsNotification>(
                    &first_workspace,
                    first_visual_cx
                ),
            ),
            (2, true)
        );

        dispatch_workspace_action(
            &first_workspace,
            menu::Cancel.boxed_clone(),
            first_visual_cx,
        );
        assert!(!has_notification::<SettingsSyncConflictsNotification>(
            &first_workspace,
            first_visual_cx
        ));

        drop(first_workspace);
        first_visual_cx.update(|window, _| window.remove_window());
        drop(first_cx);
        settle(cx);
        assert!(cx.windows().is_empty());

        bump_remote_doc(&server, json!({ "buffer_font_size": 20, "tab_size": 8 }), 0);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        assert_eq!(
            engine.read_with(cx, |engine, _| {
                engine.recent_conflicts().unwrap().conflicts.len()
            }),
            1
        );

        let (reopened_workspace, reopened_cx) = add_workspace(&fs, cx).await;
        settle(reopened_cx);
        assert!(!has_notification::<SettingsSyncConflictsNotification>(
            &reopened_workspace,
            reopened_cx
        ));
    }

    #[gpui::test]
    async fn test_suppressing_episodic_notifications_does_not_silence_later_episodes(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        enable_and_consent(&engine, cx).await;

        server.set_fetch_failure(Some(StatusCode::BAD_GATEWAY));
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 2 }),
        )
        .await;
        settle(cx);
        assert!(has_notification::<SettingsSyncFailedNotification>(
            &workspace, cx
        ));
        suppress_top_notification(&workspace, cx);
        assert!(!has_notification::<SettingsSyncFailedNotification>(
            &workspace, cx
        ));
        server.set_fetch_failure(None);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        server.set_fetch_failure(Some(StatusCode::INTERNAL_SERVER_ERROR));
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 3 }),
        )
        .await;
        settle(cx);
        assert!(has_notification::<SettingsSyncFailedNotification>(
            &workspace, cx
        ));

        server.set_fetch_failure(None);
        server.other_devices_win_the_next_pushes(3);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        settle(cx);
        assert_eq!(
            (
                engine.read_with(cx, |engine, _| engine.pause_reason()),
                has_notification::<SettingsSyncPausedNotification>(&workspace, cx),
            ),
            (Some(PauseReason::RepeatedConflicts), true)
        );
        suppress_top_notification(&workspace, cx);
        assert!(!has_notification::<SettingsSyncPausedNotification>(
            &workspace, cx
        ));
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        assert_eq!(
            engine.read_with(cx, |engine, cx| engine.activity(cx)),
            SyncActivity::On
        );
        server.other_devices_win_the_next_pushes(3);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 5 }),
        )
        .await;
        settle(cx);
        settle(cx);
        assert!(has_notification::<SettingsSyncPausedNotification>(
            &workspace, cx
        ));
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);

        bump_remote_doc(&server, server.doc().unwrap().doc, 1);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        assert!(has_notification::<SettingsSyncUpdateRequiredNotification>(
            &workspace, cx
        ));
        suppress_top_notification(&workspace, cx);
        assert!(!has_notification::<SettingsSyncUpdateRequiredNotification>(
            &workspace, cx
        ));
        bump_remote_doc(&server, server.doc().unwrap().doc, -1);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 6 }),
        )
        .await;
        settle(cx);
        bump_remote_doc(&server, server.doc().unwrap().doc, 1);
        engine.update(cx, |engine, cx| engine.retry(cx));
        settle(cx);
        assert!(has_notification::<SettingsSyncUpdateRequiredNotification>(
            &workspace, cx
        ));
        bump_remote_doc(&server, server.doc().unwrap().doc, -1);
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 7 }),
        )
        .await;
        settle(cx);

        let legacy = legacy_excluded_settings();
        write_settings(&fs, legacy.clone()).await;
        settle(cx);
        assert!(has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx));
        suppress_top_notification(&workspace, cx);
        assert!(!has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx));
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 8 }),
        )
        .await;
        settle(cx);
        write_settings(&fs, legacy).await;
        settle(cx);
        assert!(has_notification::<SettingsSyncMigrationRequiredNotification>(&workspace, cx));

        cx.update(|_, cx| show_operation_failure(&anyhow::anyhow!("first failure"), cx));
        settle(cx);
        assert!(has_notification::<SettingsSyncOperationFailedNotification>(
            &workspace, cx
        ));
        suppress_top_notification(&workspace, cx);
        assert!(!has_notification::<SettingsSyncOperationFailedNotification>(&workspace, cx));
        cx.update(|_, cx| show_operation_failure(&anyhow::anyhow!("second failure"), cx));
        settle(cx);
        assert!(has_notification::<SettingsSyncOperationFailedNotification>(
            &workspace, cx
        ));
    }

    pub(in crate::zed) fn record_issued_notification_id(id: NotificationId) {
        ISSUED_NOTIFICATION_IDS.lock().push(id);
    }

    pub(in crate::zed) fn dismiss_all_notifications(cx: &mut App) {
        let ids = std::mem::take(&mut *ISSUED_NOTIFICATION_IDS.lock());
        for id in ids {
            dismiss_app_notification(&id, cx);
        }
    }

    pub(in crate::zed) async fn init_test(
        server: Arc<FakeSettingsSyncServer>,
        cx: &mut TestAppContext,
    ) -> (Arc<FakeFs>, Entity<SettingsSyncEngine>) {
        init_test_with_flag(server, true, cx).await
    }

    pub(in crate::zed) async fn init_test_with_flag(
        server: Arc<FakeSettingsSyncServer>,
        feature_enabled: bool,
        cx: &mut TestAppContext,
    ) -> (Arc<FakeFs>, Entity<SettingsSyncEngine>) {
        ONE_TEST_AT_A_TIME.with(|_| ());
        let fs = cx.update(|cx| {
            cx.set_global(db::AppDatabase::test_new());
            let app_state = AppState::test(cx);
            AppState::set_global(app_state.clone(), cx);
            release_channel::init(Version::new(0, 0, 0), cx);
            editor::init(cx);
            dismiss_all_notifications(cx);
            app_state.fs.as_fake()
        });
        fs.insert_tree(paths::config_dir(), json!({ "settings.json": "{}" }))
            .await;
        let engine = cx.update(|cx| {
            cx.set_staff(true);
            if !feature_enabled {
                SettingsStore::update_global(cx, |store, cx| {
                    store.update_user_settings(cx, |content| {
                        content.feature_flags = Some(settings::FeatureFlagsMap(
                            [(String::from("settings-sync"), String::from("off"))]
                                .into_iter()
                                .collect(),
                        ));
                    });
                });
            }
            let engine = settings_sync::init_test(
                server,
                fs.clone(),
                PathBuf::from("/settings_sync/state.json"),
                cx,
            );
            init(cx);
            engine
        });
        (fs, engine)
    }

    pub(in crate::zed) async fn add_workspace<'a>(
        fs: &Arc<FakeFs>,
        cx: &'a mut TestAppContext,
    ) -> (Entity<Workspace>, &'a mut VisualTestContext) {
        let project = Project::test(fs.clone(), [], cx).await;
        let (multi_workspace, cx) =
            cx.add_window_view(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace =
            multi_workspace.read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone());
        (workspace, cx)
    }

    pub(in crate::zed) fn settle(cx: &mut TestAppContext) {
        for _ in 0..3 {
            cx.run_until_parked();
            cx.executor().advance_clock(Duration::from_secs(2));
        }
        cx.run_until_parked();
    }

    pub(in crate::zed) fn has_notification<T: 'static>(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> bool {
        let target_type = TypeId::of::<T>();
        workspace.read_with(cx, |workspace, _| {
            workspace.notification_ids().into_iter().any(|id| match id {
                NotificationId::Unique(type_id) | NotificationId::Composite(type_id, _) => {
                    type_id == target_type
                }
                NotificationId::Named(_) => false,
            })
        })
    }

    pub(in crate::zed) fn copyable_messages(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Vec<SharedString> {
        workspace.read_with(cx, |workspace, cx| {
            workspace
                .notification_views()
                .into_iter()
                .filter_map(|view| view.downcast::<MessageNotification>().ok())
                .filter_map(|notification| notification.read(cx).copied_text().cloned())
                .collect()
        })
    }

    pub(in crate::zed) async fn turn_sync_on(cx: &mut VisualTestContext) {
        cx.update(|_, cx| set_sync_enabled(true, <dyn Fs>::global(cx), cx))
            .await
            .unwrap();
        settle(cx);
    }

    pub(in crate::zed) async fn write_settings(fs: &Arc<FakeFs>, settings: serde_json::Value) {
        fs.atomic_write(
            paths::settings_file().clone(),
            serde_json::to_string_pretty(&settings).unwrap(),
        )
        .await
        .unwrap();
    }

    pub(in crate::zed) async fn read_settings(fs: &Arc<FakeFs>) -> serde_json::Value {
        let text = fs.load(paths::settings_file()).await.unwrap();
        settings::parse_json_with_comments(&text).unwrap()
    }

    async fn enable_and_consent(engine: &Entity<SettingsSyncEngine>, cx: &mut VisualTestContext) {
        turn_sync_on(cx).await;
        let account_id = engine.read_with(cx, |engine, _| engine.account_id().unwrap());
        engine
            .update(cx, |engine, cx| engine.accept_consent(account_id, cx))
            .await
            .unwrap();
        settle(cx);
    }

    fn bump_remote_doc(server: &FakeSettingsSyncServer, doc: serde_json::Value, epoch_delta: i64) {
        let synced = server.doc().unwrap();
        server.set_doc(SyncedSettings {
            version: synced.version + 1,
            schema_epoch: synced.schema_epoch.saturating_add_signed(epoch_delta),
            doc,
            ..synced
        });
    }

    fn conflict_count(engine: &Entity<SettingsSyncEngine>, cx: &mut VisualTestContext) -> usize {
        engine.read_with(cx, |engine, _| {
            engine.recent_conflicts().unwrap().conflicts.len()
        })
    }

    async fn revert_first_conflict(
        engine: &Entity<SettingsSyncEngine>,
        cx: &mut VisualTestContext,
    ) {
        let task = engine.update(cx, |engine, cx| {
            let path = engine.recent_conflicts().unwrap().conflicts[0].path.clone();
            engine.revert_conflicts(&[path], cx)
        });
        task.await.unwrap();
        settle(cx);
    }

    fn legacy_excluded_settings() -> serde_json::Value {
        json!({
            "settings_sync": {
                "enabled": true,
                "exclude": ["/context_servers/private/command/args"]
            },
            "context_servers": {
                "private": { "command": { "path": "server", "args": ["--token=SECRET"] } }
            }
        })
    }

    fn dispatch_workspace_action(
        workspace: &Entity<Workspace>,
        action: Box<dyn gpui::Action>,
        cx: &mut VisualTestContext,
    ) {
        cx.update(|window, cx| {
            let focus = workspace.focus_handle(cx);
            window.focus(&focus, cx);
            window.dispatch_action(action, cx);
        });
        settle(cx);
    }

    fn suppress_top_notification(workspace: &Entity<Workspace>, cx: &mut VisualTestContext) {
        dispatch_workspace_action(workspace, SuppressNotification.boxed_clone(), cx);
    }
}
