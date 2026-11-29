use std::collections::BTreeMap;
use std::mem;

use anyhow::Result;
use cloud_api_client::{
    SyncedSettingsErasureScope, SyncedSettingsGroupTarget, SyncedSettingsHost, Timestamp,
    UpdateSyncedSettingsHostBody,
};
use editor::Editor;
use feature_flags::{FeatureFlagAppExt as _, FeatureFlagViewExt as _, SettingsSyncFeatureFlag};
use fs::Fs;
use gpui::{
    AnyWindowHandle, AsyncApp, DismissEvent, ElementId, Entity, EventEmitter, FocusHandle,
    Focusable, PromptLevel, ScrollHandle, Stateful, Subscription, Task, WeakEntity, actions,
};
use settings::SettingsStore;
use settings_sync::{
    Conflict, FirstSyncChoice, PathMap, PauseReason, PendingDecision, SettingsSyncEngine,
    SyncActivity, SyncOp, SyncedSettingsHistory, SyncedSettingsHosts, set_sync_enabled,
};
use time::{OffsetDateTime, UtcOffset};
use time_format::TimestampFormat;
use ui::{
    ModalFooter, ModalHeader, Section, SectionHeader, Tooltip, prelude::*, utils::capitalize,
};
use workspace::notifications::simple_message_notification::MessageNotification;
use workspace::{
    DismissDecision, ModalView, MultiWorkspace, MultiWorkspaceEvent, Workspace,
    with_active_or_new_workspace,
};

use super::settings_sync_notifications::{
    NotificationSlot, dismiss_notification_slot, show_episodic_notification,
};

actions!(settings_sync, [OpenStatus]);

pub(super) struct SettingsSyncDecisionNotification;
pub(super) struct SettingsSyncOperationFailedNotification;

pub(super) fn init(cx: &mut App) {
    cx.on_action(|_: &OpenStatus, cx| {
        with_active_or_new_workspace(cx, |_, window, cx| {
            cx.defer_in(window, SettingsSyncStatusModal::open);
        });
    });
}

pub(super) fn open_decision_modal(
    engine: Entity<SettingsSyncEngine>,
    window: Option<AnyWindowHandle>,
    cx: &mut App,
) {
    let Some(window) = window.and_then(|window| window.downcast::<MultiWorkspace>()) else {
        if engine.read(cx).pending_decision().is_some() {
            show_decision_notification(engine.downgrade(), cx);
        }
        return;
    };
    cx.defer(move |cx| {
        let shown = window.update(cx, {
            let engine = engine.clone();
            |multi_workspace, window, cx| {
                multi_workspace
                    .workspace()
                    .clone()
                    .update(cx, |workspace, cx| {
                        show_decision_modal(workspace, engine, window, cx)
                    });
            }
        });
        if shown.is_err() && engine.read(cx).pending_decision().is_some() {
            show_decision_notification(engine.downgrade(), cx);
        }
    });
}

pub(super) fn format_conflict(conflict: &Conflict) -> String {
    let kept = match &conflict.remote {
        Some(value) => format!("kept {}", format_full_value(value)),
        None => String::from("removed"),
    };
    let changed_by = conflict
        .changed_by
        .as_ref()
        .map(|host| format!(" (changed on {host})"))
        .unwrap_or_default();
    let yours = match &conflict.local {
        Some(value) => format!("yours was {}", format_full_value(value)),
        None => String::from("you had it unset"),
    };
    format!("{kept}{changed_by}; {yours}")
}

pub(super) fn show_operation_failure(error: &anyhow::Error, cx: &mut App) {
    log::error!("settings sync: {error:#}");
    let message = format!("Settings sync: {error:#}");
    show_episodic_notification::<SettingsSyncOperationFailedNotification, _>(
        NotificationSlot::OperationFailed,
        cx,
        move |cx| {
            let message = message.clone();
            cx.new(|cx| {
                MessageNotification::new(message.clone(), cx)
                    .show_suppress_button(false)
                    .copy_text(message)
            })
        },
    );
}

const PRIVACY_POLICY_URL: &str = "https://zed.dev/privacy-policy";
const CONSENT_SYSTEM_ID_DISCLOSURE: &str = "Zed identifies this device by its existing \
    per-machine system ID, the same ID used for telemetry and client-ban enforcement.";

#[derive(Clone)]
struct GroupChoice {
    target: SyncedSettingsGroupTarget,
    label: SharedString,
    confirmation_question: String,
}

struct FirstSyncOption {
    choice: FirstSyncChoice,
    local_changes: Vec<SharedString>,
    remote_changes: Vec<SharedString>,
}

struct Confirmation {
    message: String,
    detail: String,
    confirm: &'static str,
}

fn format_full_value(value: &serde_json::Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

fn format_optional_value(value: Option<&serde_json::Value>, empty: &str) -> String {
    value.map_or_else(|| String::from(empty), format_full_value)
}

fn format_changes(ops: &[SyncOp], previous: &PathMap) -> Vec<SharedString> {
    ops.iter()
        .map(|op| {
            SharedString::from(match op {
                SyncOp::Set { path, value } => {
                    let value = format_full_value(value);
                    match previous.get(path).map(format_full_value) {
                        Some(previous_value) => {
                            format!("change {path}: {previous_value} → {value}")
                        }
                        None => format!("add {path} = {value}"),
                    }
                }
                SyncOp::Delete { path } => {
                    let previous_value = previous
                        .get(path)
                        .map(format_full_value)
                        .unwrap_or_default();
                    format!("remove {path} (was {previous_value})")
                }
            })
        })
        .collect::<Vec<_>>()
}

fn show_decision_notification(engine: WeakEntity<SettingsSyncEngine>, cx: &mut App) {
    show_episodic_notification::<SettingsSyncDecisionNotification, _>(
        NotificationSlot::Decision,
        cx,
        move |cx| {
            let engine = engine.clone();
            cx.new(|cx| {
                MessageNotification::new("Settings sync is waiting for your choice", cx)
                    .show_suppress_button(false)
                    .primary_message("Review")
                    .primary_on_click(move |window, cx| {
                        if let Some(engine) = engine.upgrade() {
                            open_decision_modal(engine, Some(window.window_handle()), cx);
                        }
                    })
            })
        },
    );
}

fn show_decision_modal(
    workspace: &mut Workspace,
    engine: Entity<SettingsSyncEngine>,
    window: &mut Window,
    cx: &mut Context<Workspace>,
) {
    if engine.read(cx).pending_decision().is_none()
        || workspace
            .active_modal::<SettingsSyncDecisionModal>(cx)
            .is_some()
    {
        return;
    }
    let status_modal = workspace.active_modal::<SettingsSyncStatusModal>(cx);
    if workspace.has_active_modal(window, cx) && status_modal.is_none() {
        show_decision_notification(engine.downgrade(), cx);
        return;
    }
    if let Some(error) = status_modal.and_then(|modal| modal.read(cx).operation_error.clone()) {
        show_operation_failure(&anyhow::Error::msg(error), cx);
    }
    dismiss_notification_slot(NotificationSlot::Decision, cx);
    workspace.toggle_modal(window, cx, |window, cx| {
        SettingsSyncDecisionModal::new(engine, window, cx)
    });
}

fn watch_exclusions<M: 'static>(
    cx: &mut Context<M>,
    exclusions: impl Fn(&mut M) -> &mut Vec<String> + 'static,
) -> (Vec<String>, Subscription) {
    let subscription = cx.observe_global::<SettingsStore>(move |modal, cx| {
        *exclusions(modal) = settings_sync::effective_exclusions(cx);
        cx.notify();
    });
    (settings_sync::effective_exclusions(cx), subscription)
}

fn finish_operation<M: 'static>(
    modal: &WeakEntity<M>,
    error: Option<anyhow::Error>,
    cx: &mut AsyncApp,
    show_in_modal: impl FnOnce(&mut M, Option<SharedString>, &mut Context<M>),
) {
    let message = error
        .as_ref()
        .map(|error| SharedString::from(capitalize(&format!("{error:#}"))));
    let shown = modal
        .update(cx, |modal, cx| show_in_modal(modal, message, cx))
        .is_ok();
    if let Some(error) = error {
        if shown {
            log::error!("settings sync: {error:#}");
        } else {
            cx.update(|cx| show_operation_failure(&error, cx));
        }
    }
}

fn hosts_by_group(hosts: &[SyncedSettingsHost]) -> BTreeMap<&str, Vec<&SyncedSettingsHost>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for host in hosts {
        groups.entry(host.group_id.as_str()).or_default().push(host);
    }
    groups
}

fn group_label(hosts: &[&SyncedSettingsHost]) -> String {
    hosts
        .iter()
        .map(|host| host.label.as_str())
        .collect::<Vec<_>>()
        .join(" + ")
}

fn build_group_choices(
    hosts: &[SyncedSettingsHost],
    exclude_group_id: Option<&str>,
    verb: &str,
    new_group_label: &'static str,
    new_group_question: &'static str,
) -> Vec<GroupChoice> {
    let groups = hosts_by_group(hosts)
        .into_iter()
        .filter(|(group_id, _)| exclude_group_id != Some(*group_id))
        .map(|(group_id, group_hosts)| {
            let last_synced = group_hosts
                .iter()
                .filter_map(|host| host.last_synced_at)
                .max_by_key(|time| time.0);
            (group_id, group_label(&group_hosts), last_synced)
        })
        .collect::<Vec<_>>();
    let mut choices = groups
        .iter()
        .enumerate()
        .map(|(index, (group_id, labels, last_synced_at))| {
            let same_labels = groups
                .iter()
                .filter(|(_, other, _)| other == labels)
                .count();
            let (label, confirmation_question) = if same_labels == 1 {
                (
                    format!("{verb} {labels}"),
                    format!("Move this device to sync with {labels}?"),
                )
            } else {
                let position = groups
                    .iter()
                    .take(index)
                    .filter(|(_, other, _)| other == labels)
                    .count()
                    + 1;
                let last_synced = format_last_synced(last_synced_at.as_ref());
                (
                    format!("{verb} group {position} of {same_labels}, {last_synced}: {labels}"),
                    format!("Move this device to group {position} of {same_labels} ({labels})?"),
                )
            };
            GroupChoice {
                target: SyncedSettingsGroupTarget::Existing {
                    group_id: String::from(*group_id),
                },
                label: SharedString::from(label),
                confirmation_question,
            }
        })
        .collect::<Vec<_>>();
    choices.push(GroupChoice {
        target: SyncedSettingsGroupTarget::New,
        label: SharedString::from(new_group_label),
        confirmation_question: String::from(new_group_question),
    });
    choices
}

fn render_group_choices<V: 'static>(
    id_prefix: &'static str,
    choices: &[GroupChoice],
    disabled: bool,
    cx: &mut Context<V>,
    on_select: impl Fn(&mut V, GroupChoice, &mut Window, &mut Context<V>) + Clone + 'static,
) -> Div {
    v_flex()
        .gap_1()
        .children(choices.iter().enumerate().map(|(index, choice)| {
            let choice = choice.clone();
            let on_select = on_select.clone();
            let text = choice.label.clone();
            sync_button(
                (id_prefix, index),
                text.clone(),
                ButtonStyle::Outlined,
                disabled,
                cx,
                move |view, window, cx| {
                    on_select(view, choice.clone(), window, cx);
                },
            )
            .full_width()
            .truncate(true)
            .tooltip(Tooltip::text(text))
        }))
}

fn sync_button<V: 'static>(
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    style: ButtonStyle,
    disabled: bool,
    cx: &mut Context<V>,
    on_click: impl Fn(&mut V, &mut Window, &mut Context<V>) + 'static,
) -> Button {
    Button::new(id, label)
        .style(style)
        .disabled(disabled)
        .on_click(cx.listener(move |view, _, window, cx| on_click(view, window, cx)))
}

fn small_button<V: 'static>(
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    disabled: bool,
    cx: &mut Context<V>,
    on_click: impl Fn(&mut V, &mut Window, &mut Context<V>) + 'static,
) -> Button {
    sync_button(id, label, ButtonStyle::Outlined, disabled, cx, on_click)
        .label_size(LabelSize::Small)
}

fn format_timestamp(timestamp: OffsetDateTime) -> String {
    time_format::format_localized_timestamp(
        timestamp,
        OffsetDateTime::now_utc(),
        UtcOffset::current_local_offset().unwrap_or(UtcOffset::UTC),
        TimestampFormat::EnhancedAbsolute,
    )
}

fn format_cloud_timestamp(timestamp: &Timestamp) -> String {
    OffsetDateTime::from_unix_timestamp(timestamp.0.timestamp())
        .map(format_timestamp)
        .unwrap_or_else(|_| timestamp.0.to_rfc3339())
}

fn format_last_synced(last_synced_at: Option<&Timestamp>) -> String {
    match last_synced_at {
        Some(time) => format!("last synced {}", format_cloud_timestamp(time)),
        None => String::from("never synced"),
    }
}

fn muted_label(text: impl Into<SharedString>) -> Label {
    Label::new(text).size(LabelSize::Small).color(Color::Muted)
}

fn modal_shell(id: &'static str, width: Rems, window: &Window, cx: &App) -> Stateful<Div> {
    let margin = window.client_inset().unwrap_or_default() * 2. + px(20.);
    let viewport = window.viewport_size();
    let rem_size = window.rem_size();
    v_flex()
        .id(id)
        .elevation_3(cx)
        .w(width
            .to_pixels(rem_size)
            .min((viewport.width - margin).max(px(0.))))
        .max_h((viewport.height - margin - rems(5.).to_pixels(rem_size)).max(px(0.)))
        .overflow_hidden()
        .debug_selector(|| String::from(id))
}

fn modal_body(id: &'static str, scroll_handle: &ScrollHandle, cx: &App) -> Stateful<Div> {
    v_flex()
        .id(id)
        .flex_1()
        .w_full()
        .min_h(rems(4.))
        .gap(DynamicSpacing::Base08.rems(cx))
        .overflow_y_scroll()
        .track_scroll(scroll_handle)
}

fn render_errors(
    errors: impl IntoIterator<Item = SharedString>,
    cx: &App,
) -> Option<Stateful<Div>> {
    let errors = errors
        .into_iter()
        .map(|error| Label::new(error).size(LabelSize::Small).color(Color::Error))
        .collect::<Vec<_>>();
    (!errors.is_empty()).then(|| {
        v_flex()
            .id("settings-sync-errors")
            .max_h(rems(8.))
            .overflow_y_scroll()
            .px(DynamicSpacing::Base12.rems(cx))
            .pb(DynamicSpacing::Base08.rems(cx))
            .debug_selector(|| String::from("settings-sync-errors"))
            .children(errors)
    })
}

fn unavailable_text(loading: bool) -> &'static str {
    if loading {
        "Loading…"
    } else {
        "Not available"
    }
}

fn render_changes(title: &'static str, changes: &[SharedString], cx: &App) -> impl IntoElement {
    v_flex()
        .gap_0p5()
        .child(muted_label(title))
        .when(changes.is_empty(), |container| {
            container.child(Label::new("No changes").size(LabelSize::Small))
        })
        .children(changes.iter().map(|change| {
            Label::new(change.clone())
                .size(LabelSize::Small)
                .buffer_font(cx)
        }))
}

fn render_property(name: &'static str, value: impl Into<SharedString>) -> Div {
    h_flex()
        .gap_2()
        .items_start()
        .child(div().w(rems(9.)).flex_none().child(muted_label(name)))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .child(Label::new(value).size(LabelSize::Small)),
        )
}

fn render_exclusions(exclusions: &[String]) -> impl IntoElement {
    v_flex()
        .gap_1()
        .debug_selector(|| String::from("settings-sync-exclusions"))
        .child(render_property("Excluded settings", exclusions.join("\n")))
        .child(muted_label(
            "Built-in exclusions also apply inside platform, release channel, and profile override scopes.",
        ))
}

struct SettingsSyncDecisionModal {
    engine: Entity<SettingsSyncEngine>,
    decision: Option<PendingDecision>,
    first_sync_options: Vec<FirstSyncOption>,
    selected_first_sync_choice: Option<FirstSyncChoice>,
    exclusions: Vec<String>,
    host_label: String,
    focus_handle: FocusHandle,
    scroll_handle: ScrollHandle,
    preview_scroll_handle: ScrollHandle,
    error: Option<SharedString>,
    turn_off_failed: bool,
    operation_in_flight: bool,
    accepting_consent: bool,
    dismissing_for_hidden_workspace: bool,
    _engine_subscription: Subscription,
    _settings_subscription: Subscription,
    _workspace_subscription: Option<Subscription>,
}

impl SettingsSyncDecisionModal {
    fn new(
        engine: Entity<SettingsSyncEngine>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let engine_subscription = cx.observe_in(&engine, window, |modal, engine, window, cx| {
            if engine.read(cx).pending_decision().is_none() {
                cx.emit(DismissEvent);
            } else {
                modal.refresh(window, cx);
                cx.notify();
            }
        });
        let (exclusions, settings_subscription) =
            watch_exclusions(cx, |modal: &mut Self| &mut modal.exclusions);
        cx.on_release(|modal, cx| {
            if modal.engine.read(cx).pending_decision().is_some() {
                show_decision_notification(modal.engine.downgrade(), cx);
            }
        })
        .detach();
        let workspace_subscription =
            window
                .root::<MultiWorkspace>()
                .flatten()
                .map(|multi_workspace| {
                    cx.subscribe(&multi_workspace, |modal, _, event, cx| {
                        if let MultiWorkspaceEvent::ActiveWorkspaceChanged { .. } = event {
                            modal.dismissing_for_hidden_workspace = true;
                            cx.emit(DismissEvent);
                        }
                    })
                });
        let mut modal = Self {
            engine,
            decision: None,
            first_sync_options: Vec::new(),
            selected_first_sync_choice: None,
            exclusions,
            host_label: settings_sync::default_host_label(),
            focus_handle: cx.focus_handle(),
            scroll_handle: ScrollHandle::new(),
            preview_scroll_handle: ScrollHandle::new(),
            error: None,
            turn_off_failed: false,
            operation_in_flight: false,
            accepting_consent: false,
            dismissing_for_hidden_workspace: false,
            _engine_subscription: engine_subscription,
            _settings_subscription: settings_subscription,
            _workspace_subscription: workspace_subscription,
        };
        modal.refresh(window, cx);
        modal
    }

    fn refresh(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let decision = self.engine.read(cx).pending_decision();
        if decision == self.decision.as_ref() {
            return;
        }
        let had_decision = self.decision.is_some();
        let variant_changed = match (&self.decision, decision) {
            (Some(previous), Some(current)) => {
                mem::discriminant(previous) != mem::discriminant(current)
            }
            (previous, current) => previous.is_some() != current.is_some(),
        };
        if variant_changed {
            self.error = None;
            self.turn_off_failed = false;
        }
        let decision = decision.cloned();
        self.first_sync_options = match &decision {
            Some(PendingDecision::FirstSync(preview)) => preview
                .choices()
                .into_iter()
                .map(|choice| {
                    let (local_changes, remote_changes) = preview.changes(choice);
                    FirstSyncOption {
                        choice,
                        local_changes: format_changes(&local_changes, &preview.local),
                        remote_changes: format_changes(&remote_changes, &preview.remote),
                    }
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        self.selected_first_sync_choice = self
            .selected_first_sync_choice
            .filter(|selected| {
                self.first_sync_options
                    .iter()
                    .any(|option| option.choice == *selected)
            })
            .or_else(|| self.first_sync_options.first().map(|option| option.choice));
        self.decision = decision;
        if had_decision {
            window.focus(&self.focus_handle, cx);
        }
        cx.notify();
    }

    fn cancel(&mut self, _: &menu::Cancel, _window: &mut Window, cx: &mut Context<Self>) {
        cx.emit(DismissEvent);
    }

    fn turn_off(&mut self, cx: &mut Context<Self>) {
        if self.operation_in_flight {
            return;
        }
        let task = set_sync_enabled(false, <dyn Fs>::global(cx), cx);
        self.track_operation(task, true, cx);
    }

    fn accept_consent(&mut self, cx: &mut Context<Self>) {
        if self.operation_in_flight {
            return;
        }
        let Some(PendingDecision::Consent { account_id }) = self.decision else {
            return;
        };
        let task = self
            .engine
            .update(cx, |engine, cx| engine.accept_consent(account_id, cx));
        self.accepting_consent = true;
        self.track_operation(task, false, cx);
    }

    fn join_group(&mut self, target: SyncedSettingsGroupTarget, cx: &mut Context<Self>) {
        if self.operation_in_flight || self.engine.read(cx).membership_change_in_flight() {
            return;
        }
        let Some(PendingDecision::JoinGroup { account_id, .. }) = self.decision else {
            return;
        };
        let label = self.host_label.clone();
        let task = self.engine.update(cx, |engine, cx| {
            engine.join_group(account_id, target, label, cx)
        });
        self.track_operation(task, false, cx);
    }

    fn select_first_sync_choice(&mut self, choice: FirstSyncChoice, cx: &mut Context<Self>) {
        if self.selected_first_sync_choice != Some(choice)
            && self
                .first_sync_options
                .iter()
                .any(|option| option.choice == choice)
        {
            self.selected_first_sync_choice = Some(choice);
            cx.notify();
        }
    }

    fn choose_first_sync(&mut self, choice: FirstSyncChoice, cx: &mut Context<Self>) {
        if self.operation_in_flight {
            return;
        }
        let Some(PendingDecision::FirstSync(preview)) = self.decision.clone() else {
            return;
        };
        self.engine.update(cx, |engine, cx| {
            engine.choose_first_sync(preview, choice, cx)
        });
    }

    fn track_operation<T: 'static>(
        &mut self,
        task: Task<Result<T>>,
        is_turn_off: bool,
        cx: &mut Context<Self>,
    ) {
        self.operation_in_flight = true;
        self.error = None;
        self.turn_off_failed = false;
        cx.spawn(async move |modal, cx| {
            let error = task.await.err();
            finish_operation(&modal, error, cx, move |modal, error, cx| {
                modal.operation_in_flight = false;
                modal.accepting_consent = false;
                modal.turn_off_failed = is_turn_off && error.is_some();
                modal.error = error;
                cx.notify();
            });
        })
        .detach();
        cx.notify();
    }

    fn render_consent(&self, cx: &mut Context<Self>) -> (ModalHeader, Section, AnyElement) {
        let asked_again = self
            .engine
            .read(cx)
            .state()
            .is_some_and(|state| !state.consented && state.group_id.is_some());
        let section = Section::new()
            .when(asked_again, |section| {
                section.child(Label::new(
                    "Settings sync asks again because the cloud copy was erased, or this device was moved to another sync group.",
                ))
            })
            .child(Label::new(
                "Settings sync uploads your settings.json, minus excluded settings, to Zed Cloud, where it is stored under your Zed account and synced to the other devices in this device's sync group.",
            ))
            .child(Label::new(
                "Your settings may contain values you consider sensitive, such as server addresses, file paths, or tokens. Add their JSON pointers, such as \"/lsp/rust-analyzer/initialization_options\", to settings_sync.exclude to keep them on this device.",
            ))
            .child(Label::new("Secrets stored in your system keychain are never synced."))
            .child(div().debug_selector(|| String::from(CONSENT_SYSTEM_ID_DISCLOSURE)).child(Label::new(CONSENT_SYSTEM_ID_DISCLOSURE)))
            .child(
                h_flex().child(
                    Button::new("settings-sync-privacy-policy", "Privacy Policy")
                        .style(ButtonStyle::Subtle)
                        .end_icon(Icon::new(IconName::ArrowUpRight).size(IconSize::XSmall).color(Color::Muted))
                        .on_click(|_, _, cx| cx.open_url(PRIVACY_POLICY_URL)),
                ),
            )
            .child(render_exclusions(&self.exclusions));
        let buttons = h_flex()
            .gap_2()
            .child(
                div()
                    .debug_selector(|| String::from("settings-sync-consent-cancel"))
                    .child(sync_button(
                        "settings-sync-consent-cancel",
                        "Cancel",
                        ButtonStyle::Filled,
                        self.operation_in_flight,
                        cx,
                        |_, _, cx| cx.emit(DismissEvent),
                    )),
            )
            .child(
                sync_button(
                    "settings-sync-consent-enable",
                    "Enable Settings Sync",
                    ButtonStyle::Filled,
                    self.operation_in_flight,
                    cx,
                    |modal, _, cx| modal.accept_consent(cx),
                )
                .loading(self.accepting_consent),
            )
            .into_any_element();
        (
            ModalHeader::new()
                .headline("Enable Settings Sync")
                .show_dismiss_button(true),
            section,
            buttons,
        )
    }

    fn render_join_group(
        &self,
        hosts: &[SyncedSettingsHost],
        cx: &mut Context<Self>,
    ) -> (ModalHeader, Section, AnyElement) {
        let choices = build_group_choices(hosts, None, "Sync with", "Start a New Sync Group", "");
        let description = if choices.len() == 1 {
            "No other device of your account syncs settings yet. Start a sync group for this device."
        } else {
            "Settings sync already runs on other devices of your account. Choose which devices this one syncs with."
        };
        let disabled =
            self.operation_in_flight || self.engine.read(cx).membership_change_in_flight();
        let this_label = &self.host_label;
        let section = Section::new()
            .child(Label::new(description).color(Color::Muted))
            .child(muted_label(format!(
                "Your other devices will list this device as \"{this_label}\". You can rename it later in the settings sync status."
            )))
            .child(render_group_choices("settings-sync-join-group", &choices, disabled, cx, |modal, choice, _, cx| {
                modal.join_group(choice.target, cx);
            }));
        (
            ModalHeader::new()
                .headline("Choose a Sync Group")
                .show_dismiss_button(true),
            section,
            self.render_turn_off(cx),
        )
    }

    fn render_first_sync(&self, cx: &mut Context<Self>) -> (ModalHeader, Section, AnyElement) {
        let empty_group = matches!(&self.decision, Some(PendingDecision::FirstSync(preview)) if preview.remote_version.is_none());
        let (headline, description) = if empty_group {
            (
                "Upload Your Settings",
                "This sync group has no cloud copy yet. Nothing is uploaded until you review and confirm what this device uploads.",
            )
        } else {
            (
                "Combine Your Settings",
                "Both this device and Zed Cloud have settings. Nothing changes until you choose how to combine them.",
            )
        };
        let selected_option = self
            .selected_first_sync_choice
            .and_then(|choice| {
                self.first_sync_options
                    .iter()
                    .find(|option| option.choice == choice)
            })
            .or_else(|| self.first_sync_options.first());
        let mut section = Section::new().child(Label::new(description).color(Color::Muted));
        if self.first_sync_options.len() > 1 {
            let selected_choice = selected_option.map(|option| option.choice);
            let choice_buttons =
                self.first_sync_options
                    .iter()
                    .enumerate()
                    .map(|(index, option)| {
                        let choice = option.choice;
                        let label = match choice {
                            FirstSyncChoice::Merge => "Merge",
                            FirstSyncChoice::ReplaceLocal => "Keep Cloud",
                            FirstSyncChoice::ReplaceRemote => "Keep Local",
                        };
                        let style = if selected_choice == Some(choice) {
                            ButtonStyle::Filled
                        } else {
                            ButtonStyle::Outlined
                        };
                        sync_button(
                            ("settings-sync-first-sync-choice", index),
                            label,
                            style,
                            self.operation_in_flight,
                            cx,
                            move |modal, _, cx| {
                                modal.select_first_sync_choice(choice, cx);
                            },
                        )
                    });
            section = section.child(h_flex().gap_1().flex_wrap().children(choice_buttons));
        }
        if let Some(option) = selected_option {
            let choice = option.choice;
            let (title, description) = match choice {
                FirstSyncChoice::ReplaceRemote if empty_group => (
                    "Upload This Device's Settings",
                    "Start this sync group with this device's settings.",
                ),
                FirstSyncChoice::Merge => (
                    "Merge",
                    "Keep settings from both; where both set a different value, the cloud value wins.",
                ),
                FirstSyncChoice::ReplaceLocal => (
                    "Replace This Device's Settings",
                    "Use the cloud copy on this device. Excluded settings stay as they are.",
                ),
                FirstSyncChoice::ReplaceRemote => (
                    "Replace Cloud Copy",
                    "Upload this device's settings, replacing what your other devices sync.",
                ),
            };
            let show_local = !option.local_changes.is_empty() || option.remote_changes.is_empty();
            let show_remote = !option.remote_changes.is_empty() || option.local_changes.is_empty();
            section = section.child(
                v_flex()
                    .gap_2()
                    .p_2()
                    .rounded_sm()
                    .border_1()
                    .border_color(cx.theme().colors().border_variant)
                    .child(
                        h_flex()
                            .justify_between()
                            .flex_wrap()
                            .gap_2()
                            .child(div().flex_1().min_w_0().child(Label::new(title)))
                            .child(sync_button(
                                "settings-sync-first-sync-choose",
                                "Choose",
                                ButtonStyle::Filled,
                                self.operation_in_flight,
                                cx,
                                move |modal, _, cx| modal.choose_first_sync(choice, cx),
                            )),
                    )
                    .child(muted_label(description))
                    .child(
                        v_flex()
                            .id("settings-sync-first-sync-preview")
                            .debug_selector(|| String::from("settings-sync-first-sync-preview"))
                            .max_h(rems(20.))
                            .overflow_y_scroll()
                            .track_scroll(&self.preview_scroll_handle)
                            .gap_2()
                            .when(show_local, |preview| {
                                preview.child(render_changes(
                                    "Changes to this device's settings.json:",
                                    &option.local_changes,
                                    cx,
                                ))
                            })
                            .when(show_remote, |preview| {
                                preview.child(render_changes(
                                    "Changes to the cloud copy:",
                                    &option.remote_changes,
                                    cx,
                                ))
                            }),
                    ),
            );
        }
        (
            ModalHeader::new()
                .headline(headline)
                .show_dismiss_button(true),
            section,
            self.render_turn_off(cx),
        )
    }

    fn render_turn_off(&self, cx: &mut Context<Self>) -> AnyElement {
        h_flex()
            .gap_2()
            .when(self.operation_in_flight, |footer| {
                footer.child(muted_label("Working…"))
            })
            .child(sync_button(
                "settings-sync-turn-off",
                "Turn Off Settings Sync",
                ButtonStyle::Outlined,
                self.operation_in_flight,
                cx,
                |modal, _, cx| modal.turn_off(cx),
            ))
            .into_any_element()
    }
}

impl EventEmitter<DismissEvent> for SettingsSyncDecisionModal {}

impl Focusable for SettingsSyncDecisionModal {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl ModalView for SettingsSyncDecisionModal {
    fn on_before_dismiss(
        &mut self,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> DismissDecision {
        if self.dismissing_for_hidden_workspace || self.turn_off_failed {
            return DismissDecision::Dismiss(true);
        }
        if matches!(self.decision, Some(PendingDecision::Consent { .. }))
            && matches!(
                self.engine.read(cx).pending_decision(),
                Some(PendingDecision::Consent { .. })
            )
        {
            self.turn_off(cx);
            return DismissDecision::Pending;
        }
        DismissDecision::Dismiss(true)
    }
}

impl Render for SettingsSyncDecisionModal {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let (header, section, end_slot) = match &self.decision {
            Some(PendingDecision::Consent { .. }) | None => self.render_consent(cx),
            Some(PendingDecision::JoinGroup { hosts, .. }) => self.render_join_group(hosts, cx),
            Some(PendingDecision::FirstSync(_)) => self.render_first_sync(cx),
        };
        let width = if matches!(self.decision, Some(PendingDecision::FirstSync(_))) {
            rems(44.)
        } else {
            rems(36.)
        };
        modal_shell("settings-sync-decision-modal", width, window, cx)
            .key_context("SettingsSyncDecisionModal")
            .track_focus(&self.focus_handle)
            .on_action(cx.listener(Self::cancel))
            .child(header)
            .child(
                modal_body("settings-sync-decision-body", &self.scroll_handle, cx).child(section),
            )
            .children(render_errors(self.error.clone(), cx))
            .child(ModalFooter::new().end_slot(end_slot))
    }
}

fn engine_can_restore_history(engine: &SettingsSyncEngine, cx: &App) -> bool {
    let activity = engine.activity(cx);
    (activity == SyncActivity::On || activity == SyncActivity::Failing)
        && !engine.update_required_notified()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HostsLoadedFor {
    account_id: Option<u32>,
    group_id: Option<String>,
    hosts_revision: u64,
}

impl HostsLoadedFor {
    fn current(engine: &Entity<SettingsSyncEngine>, cx: &App) -> Self {
        let engine = engine.read(cx);
        Self {
            account_id: engine.account_id(),
            group_id: engine.state().and_then(|state| state.group_id.clone()),
            hosts_revision: engine.hosts_revision(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HistoryLoadedFor {
    account_id: Option<u32>,
    group_id: Option<String>,
    server_version: Option<u64>,
    feature_enabled: bool,
}

impl HistoryLoadedFor {
    fn current(engine: &Entity<SettingsSyncEngine>, cx: &App) -> Self {
        let engine = engine.read(cx);
        Self {
            account_id: engine.account_id(),
            group_id: engine.state().and_then(|state| state.group_id.clone()),
            server_version: engine
                .state()
                .and_then(|state| state.base.as_ref())
                .map(|base| base.server_version),
            feature_enabled: cx.has_flag::<SettingsSyncFeatureFlag>(),
        }
    }
}

struct SettingsSyncStatusModal {
    engine: Entity<SettingsSyncEngine>,
    focus_handle: FocusHandle,
    scroll_handle: ScrollHandle,
    conflicts_scroll_handle: ScrollHandle,
    label_editor: Entity<Editor>,
    hosts: Option<SyncedSettingsHosts>,
    history: Option<SyncedSettingsHistory>,
    observed_account_id: Option<u32>,
    exclusions: Vec<String>,
    hosts_loaded_for: Option<HostsLoadedFor>,
    history_loaded_for: Option<HistoryLoadedFor>,
    hosts_failed_for: Option<HostsLoadedFor>,
    history_failed_for: Option<HistoryLoadedFor>,
    hosts_load_error: Option<SharedString>,
    history_load_error: Option<SharedString>,
    operation_error: Option<SharedString>,
    last_websocket_connected: bool,
    hosts_loading: bool,
    history_loading: bool,
    operation_in_flight: bool,
    hosts_task: Task<()>,
    history_task: Task<()>,
    _engine_subscription: Subscription,
    _flag_subscription: Subscription,
    _settings_subscription: Subscription,
    _workspace_subscription: Option<Subscription>,
}

impl SettingsSyncStatusModal {
    fn open(workspace: &mut Workspace, window: &mut Window, cx: &mut Context<Workspace>) {
        if let Some(modal) = workspace.active_modal::<Self>(cx) {
            let focus_handle = modal.focus_handle(cx);
            if !focus_handle.contains_focused(window, cx) {
                window.focus(&focus_handle, cx);
            }
            return;
        }
        let Some(engine) = settings_sync::engine(cx) else {
            return;
        };
        workspace.toggle_modal(window, cx, |window, cx| Self::new(engine, window, cx));
    }

    fn new(
        engine: Entity<SettingsSyncEngine>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let label_editor = cx.new(|cx| {
            let mut editor = Editor::single_line(window, cx);
            editor.set_placeholder_text("Name for this device", window, cx);
            editor
        });
        let engine_subscription = cx.observe_in(&engine, window, |modal, _, window, cx| {
            modal.reload_if_needed(window, cx);
            cx.notify();
        });
        let flag_subscription =
            cx.observe_flag::<SettingsSyncFeatureFlag, _>(window, |_, modal, window, cx| {
                modal.reload_if_needed(window, cx);
                cx.notify();
            });
        let (exclusions, settings_subscription) =
            watch_exclusions(cx, |modal: &mut Self| &mut modal.exclusions);
        let workspace_subscription =
            window
                .root::<MultiWorkspace>()
                .flatten()
                .map(|multi_workspace| {
                    cx.subscribe(&multi_workspace, |_, _, event, cx| {
                        if let MultiWorkspaceEvent::ActiveWorkspaceChanged { .. } = event {
                            cx.emit(DismissEvent);
                        }
                    })
                });
        engine.update(cx, |engine, cx| engine.ensure_state_loaded(cx));
        let (observed_account_id, last_websocket_connected) = {
            let engine = engine.read(cx);
            (engine.account_id(), engine.is_websocket_connected())
        };
        let mut modal = Self {
            engine,
            focus_handle: cx.focus_handle(),
            scroll_handle: ScrollHandle::new(),
            conflicts_scroll_handle: ScrollHandle::new(),
            label_editor,
            hosts: None,
            history: None,
            observed_account_id,
            exclusions,
            hosts_loaded_for: None,
            history_loaded_for: None,
            hosts_failed_for: None,
            history_failed_for: None,
            hosts_load_error: None,
            history_load_error: None,
            operation_error: None,
            last_websocket_connected,
            hosts_loading: false,
            history_loading: false,
            operation_in_flight: false,
            hosts_task: Task::ready(()),
            history_task: Task::ready(()),
            _engine_subscription: engine_subscription,
            _flag_subscription: flag_subscription,
            _settings_subscription: settings_subscription,
            _workspace_subscription: workspace_subscription,
        };
        modal.reload(window, cx);
        modal
    }

    fn sync_account(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let current_account_id = self.engine.read(cx).account_id();
        if current_account_id == self.observed_account_id {
            return false;
        }
        self.observed_account_id = current_account_id;
        self.hosts = None;
        self.history = None;
        self.hosts_loaded_for = None;
        self.history_loaded_for = None;
        self.hosts_failed_for = None;
        self.history_failed_for = None;
        self.hosts_load_error = None;
        self.history_load_error = None;
        self.operation_error = None;
        self.hosts_loading = false;
        self.history_loading = false;
        self.hosts_task = Task::ready(());
        self.history_task = Task::ready(());
        self.label_editor.update(cx, |editor, cx| {
            if !editor.text(cx).is_empty() {
                editor.set_text(String::new(), window, cx);
            }
        });
        true
    }

    fn reload_if_needed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.sync_account(window, cx);
        let websocket_connected = self.engine.read(cx).is_websocket_connected();
        let websocket_reconnected = !self.last_websocket_connected && websocket_connected;
        self.last_websocket_connected = websocket_connected;
        if websocket_reconnected {
            self.hosts_loaded_for = None;
            self.history_loaded_for = None;
            self.hosts_failed_for = None;
            self.history_failed_for = None;
            self.hosts_loading = false;
            self.history_loading = false;
            self.hosts_task = Task::ready(());
            self.history_task = Task::ready(());
        }
        if self.operation_in_flight {
            return;
        }
        let hosts_target = HostsLoadedFor::current(&self.engine, cx);
        if (hosts_target.account_id.is_none() || !self.hosts_loading)
            && self.hosts_loaded_for.as_ref() != Some(&hosts_target)
            && self.hosts_failed_for.as_ref() != Some(&hosts_target)
        {
            self.reload_hosts(window, cx);
        }
        let history_target = HistoryLoadedFor::current(&self.engine, cx);
        if ((!history_target.feature_enabled || history_target.account_id.is_none())
            || !self.history_loading)
            && self.history_loaded_for.as_ref() != Some(&history_target)
            && self.history_failed_for.as_ref() != Some(&history_target)
        {
            self.reload_history(window, cx);
        }
    }

    fn reload(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.sync_account(window, cx);
        self.reload_hosts(window, cx);
        self.reload_history(window, cx);
    }

    fn reload_hosts(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.sync_account(window, cx) {
            self.reload(window, cx);
            return;
        }
        let requested_for = HostsLoadedFor::current(&self.engine, cx);
        if requested_for.account_id.is_none() {
            self.hosts_loaded_for = Some(requested_for);
            self.hosts_failed_for = None;
            self.hosts_loading = false;
            self.hosts_task = Task::ready(());
            self.hosts_load_error = None;
            self.set_hosts(None, window, cx);
            cx.notify();
            return;
        }
        let hosts = self.engine.update(cx, |engine, cx| engine.list_hosts(cx));
        self.hosts_failed_for = None;
        self.hosts_loading = true;
        self.hosts_task = cx.spawn_in(window, async move |modal, cx| {
            let hosts = hosts.await;
            modal
                .update_in(cx, |modal, window, cx| {
                    modal.hosts_loading = false;
                    if modal.sync_account(window, cx) {
                        modal.reload(window, cx);
                        return;
                    }
                    if HostsLoadedFor::current(&modal.engine, cx) != requested_for {
                        modal.reload_hosts(window, cx);
                        return;
                    }
                    match hosts {
                        Ok(hosts) => {
                            modal.hosts_loaded_for = Some(requested_for);
                            modal.hosts_failed_for = None;
                            modal.set_hosts(Some(hosts), window, cx);
                            modal.hosts_load_error = None;
                        }
                        Err(error) => {
                            modal.hosts_loaded_for = None;
                            modal.hosts_failed_for = Some(requested_for);
                            modal.set_hosts(None, window, cx);
                            modal.hosts_load_error = Some(SharedString::from(format!(
                                "Could not load devices: {error:#}"
                            )));
                        }
                    }
                    cx.notify();
                })
                .ok();
        });
        cx.notify();
    }

    fn reload_history(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.sync_account(window, cx) {
            self.reload(window, cx);
            return;
        }
        let requested_for = HistoryLoadedFor::current(&self.engine, cx);
        if !requested_for.feature_enabled || requested_for.account_id.is_none() {
            self.history_loaded_for = Some(requested_for);
            self.history_failed_for = None;
            self.history_loading = false;
            self.history_task = Task::ready(());
            self.history_load_error = None;
            self.history = None;
            cx.notify();
            return;
        }
        let history = self.engine.update(cx, |engine, cx| engine.list_history(cx));
        self.history_failed_for = None;
        self.history_loading = true;
        self.history_task = cx.spawn_in(window, async move |modal, cx| {
            let history = history.await;
            modal
                .update_in(cx, |modal, window, cx| {
                    modal.history_loading = false;
                    if modal.sync_account(window, cx) {
                        modal.reload(window, cx);
                        return;
                    }
                    if HistoryLoadedFor::current(&modal.engine, cx) != requested_for {
                        modal.reload_history(window, cx);
                        return;
                    }
                    match history {
                        Ok(history) => {
                            modal.history_loaded_for = Some(requested_for);
                            modal.history_failed_for = None;
                            modal.history = Some(history);
                            modal.history_load_error = None;
                        }
                        Err(error) => {
                            modal.history_loaded_for = None;
                            modal.history_failed_for = Some(requested_for);
                            modal.history = None;
                            modal.history_load_error = Some(SharedString::from(format!(
                                "Could not load history: {error:#}"
                            )));
                        }
                    }
                    cx.notify();
                })
                .ok();
        });
        cx.notify();
    }

    fn hosts_for_current_account(&self, cx: &App) -> Option<&SyncedSettingsHosts> {
        let account_id = self.engine.read(cx).account_id()?;
        self.hosts
            .as_ref()
            .filter(|hosts| hosts.account_id == account_id)
    }

    fn history_for_current_account(&self, cx: &App) -> Option<&SyncedSettingsHistory> {
        let account_id = self.engine.read(cx).account_id()?;
        self.history
            .as_ref()
            .filter(|history| history.account_id == account_id)
    }

    fn can_restore_history(&self, cx: &App) -> bool {
        let Some(history_state) = self.history_for_current_account(cx) else {
            return false;
        };
        engine_can_restore_history(self.engine.read(cx), cx)
            && !self.operation_in_flight
            && !self.history_loading
            && history_state.group_id.is_some()
    }

    fn hosts_account_id(&self, cx: &App) -> Option<u32> {
        Some(self.hosts_for_current_account(cx)?.account_id)
    }

    fn this_host(&self, cx: &App) -> Option<&SyncedSettingsHost> {
        let this_system_id = self.engine.read(cx).this_system_id()?;
        let hosts = &self.hosts_for_current_account(cx)?.hosts;
        hosts.iter().find(|host| host.system_id == this_system_id)
    }

    fn current_group_id(&self, cx: &App) -> Option<String> {
        let engine = self.engine.read(cx);
        let account_id = engine.account_id()?;
        if !self.hosts_loading
            && self.hosts_loaded_for.as_ref().is_some_and(|loaded| {
                loaded.account_id == Some(account_id)
                    && loaded.group_id.as_deref()
                        == engine.state().and_then(|state| state.group_id.as_deref())
                    && loaded.hosts_revision == engine.hosts_revision()
            })
            && let Some(hosts) = self
                .hosts
                .as_ref()
                .filter(|hosts| hosts.account_id == account_id)
        {
            let this_system_id = engine.this_system_id()?;
            return hosts
                .hosts
                .iter()
                .find(|host| host.system_id == this_system_id)
                .map(|host| host.group_id.clone());
        }
        engine
            .state()
            .filter(|state| state.user_id == Some(account_id))
            .and_then(|state| state.group_id.clone())
    }

    fn set_hosts(
        &mut self,
        hosts: Option<SyncedSettingsHosts>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let previous_label = self.this_host(cx).map(|host| host.label.clone());
        self.hosts = hosts;
        let label = self
            .this_host(cx)
            .map(|host| host.label.clone())
            .unwrap_or_default();
        self.label_editor.update(cx, |editor, cx| {
            let text = editor.text(cx);
            if text != label
                && ((previous_label.is_none() && text.is_empty()) || Some(text) == previous_label)
            {
                editor.set_text(label, window, cx);
            }
        });
    }

    fn cancel(&mut self, _: &menu::Cancel, _: &mut Window, cx: &mut Context<Self>) {
        cx.emit(DismissEvent);
    }

    fn confirm(&mut self, _: &menu::Confirm, window: &mut Window, cx: &mut Context<Self>) {
        if self.label_editor.focus_handle(cx).is_focused(window) {
            self.rename_this_device(window, cx);
        } else {
            cx.propagate();
        }
    }

    fn run_operation<T: 'static>(
        &mut self,
        confirmation: Option<Confirmation>,
        window: &mut Window,
        cx: &mut Context<Self>,
        start: impl FnOnce(&mut SettingsSyncEngine, &mut Context<SettingsSyncEngine>) -> Task<Result<T>>
        + 'static,
    ) {
        if self.operation_in_flight {
            return;
        }
        self.operation_in_flight = true;
        self.operation_error = None;
        let answer = confirmation.map(|confirmation| {
            window.prompt(
                PromptLevel::Warning,
                &confirmation.message,
                Some(&confirmation.detail),
                &[confirmation.confirm, "Cancel"],
                cx,
            )
        });
        let engine = self.engine.clone();
        cx.spawn_in(window, async move |modal, cx| {
            if let Some(answer) = answer {
                if answer.await.ok() != Some(0) {
                    modal
                        .update_in(cx, |modal, window, cx| {
                            modal.operation_in_flight = false;
                            modal.reload_if_needed(window, cx);
                            cx.notify();
                        })
                        .ok();
                    return;
                }
                if modal.upgrade().is_none() {
                    return;
                }
            }
            let error = engine.update(cx, start).await.err();
            let had_error = error.is_some();
            finish_operation(&modal, error, cx, |modal, error, cx| {
                modal.operation_in_flight = false;
                modal.operation_error = error;
                cx.notify();
            });
            modal
                .update_in(cx, |modal, window, cx| {
                    if had_error {
                        modal.reload(window, cx);
                    } else {
                        modal.reload_if_needed(window, cx);
                    }
                })
                .ok();
        })
        .detach();
        cx.notify();
    }

    fn rename_this_device(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.operation_in_flight || self.hosts_loading {
            return;
        }
        let Some(account_id) = self.hosts_account_id(cx) else {
            return;
        };
        let Some(this_host) = self.this_host(cx) else {
            return;
        };
        let system_id = this_host.system_id.clone();
        let expected_device_id = this_host.id.clone();
        let text = self.label_editor.read(cx).text(cx);
        let label = text.trim().to_string();
        if label.is_empty() {
            self.operation_error = Some(SharedString::from("Enter a name for this device"));
            cx.notify();
            return;
        }
        if label != text {
            self.label_editor.update(cx, |editor, cx| {
                editor.set_text(label.clone(), window, cx);
            });
        }
        self.run_operation(None, window, cx, move |engine, cx| {
            engine.update_host(
                account_id,
                system_id,
                UpdateSyncedSettingsHostBody {
                    label: Some(label),
                    group: None,
                    expected_device_id,
                    expected_current_group_id: None,
                },
                cx,
            )
        });
    }

    fn move_this_device(
        &mut self,
        choice: GroupChoice,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.operation_in_flight
            || self.hosts_loading
            || self.engine.read(cx).membership_change_in_flight()
        {
            return;
        }
        let Some(account_id) = self.hosts_account_id(cx) else {
            return;
        };
        let Some(this_host) = self.this_host(cx) else {
            return;
        };
        let expected_device_id = this_host.id.clone();
        let expected_current_group_id = this_host.group_id.clone();
        let last_device_note = self.last_device_note(this_host, cx);
        let confirmation = Confirmation {
            message: choice.confirmation_question,
            detail: format!(
                "This device stops syncing with its current group. If its settings differ from \
                 the new group's, you choose how to combine them before anything changes.\
                 {last_device_note}"
            ),
            confirm: "Move",
        };
        let target = choice.target;
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.move_current_host(
                account_id,
                expected_device_id,
                expected_current_group_id,
                target,
                cx,
            )
        });
    }

    fn remove_host(
        &mut self,
        host: SyncedSettingsHost,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.operation_in_flight || self.hosts_loading {
            return;
        }
        let Some(account_id) = self.hosts_account_id(cx) else {
            return;
        };
        let label = &host.label;
        let confirmation = Confirmation {
            message: format!("Remove {label} from settings sync?"),
            detail: format!(
                "That device stops syncing until it joins a sync group again. \
                 Its settings file is not changed.{}",
                self.last_device_note(&host, cx)
            ),
            confirm: "Remove",
        };
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.remove_host(account_id, host.system_id, host.id, host.group_id, cx)
        });
    }

    fn restore_revision(&mut self, version: u64, window: &mut Window, cx: &mut Context<Self>) {
        if !self.can_restore_history(cx) {
            return;
        }
        let Some((account_id, group_id)) =
            self.history_for_current_account(cx).and_then(|history| {
                history
                    .revisions
                    .iter()
                    .any(|revision| revision.version == version)
                    .then_some(())?;
                Some((history.account_id, history.group_id.clone()?))
            })
        else {
            return;
        };
        let confirmation = Confirmation {
            message: format!("Restore settings from version {version}?"),
            detail: String::from(
                "Synced settings in your settings.json are replaced with that version; \
                 excluded settings stay as they are. The result then syncs to your other devices.",
            ),
            confirm: "Restore",
        };
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            if !engine_can_restore_history(engine, cx) {
                return Task::ready(Err(anyhow::anyhow!(
                    "settings sync is not ready to restore history; restore cancelled"
                )));
            }
            engine.restore_revision(version, account_id, group_id, cx)
        });
    }

    fn last_device_note(&self, host: &SyncedSettingsHost, cx: &App) -> &'static str {
        let group_size = self
            .hosts_for_current_account(cx)
            .into_iter()
            .flat_map(|hosts| &hosts.hosts)
            .filter(|other| other.group_id == host.group_id)
            .count();
        if group_size == 1 {
            " It is the last device in its sync group, so that group's cloud copy and history \
             are deleted."
        } else {
            " If no other device is left in its sync group by then, that group's cloud copy \
             and history are deleted."
        }
    }

    fn erase(
        &mut self,
        scope: SyncedSettingsErasureScope,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.operation_in_flight {
            return;
        }
        if scope == SyncedSettingsErasureScope::Group
            && (self.hosts_loading || self.hosts_load_error.is_some())
        {
            return;
        }
        let Some(account_id) = self.engine.read(cx).account_id() else {
            self.operation_error = Some(SharedString::from("Sign in to Zed to erase cloud copies"));
            cx.notify();
            return;
        };
        let (expected_group_id, expected_device_id) = match scope {
            SyncedSettingsErasureScope::Group => {
                let Some(this_host) = self.this_host(cx) else {
                    return;
                };
                (Some(this_host.group_id.clone()), Some(this_host.id.clone()))
            }
            SyncedSettingsErasureScope::Account => (None, None),
        };
        let confirmation = match scope {
            SyncedSettingsErasureScope::Group => Confirmation {
                message: String::from("Erase this sync group's cloud copy?"),
                detail: String::from(
                    "The cloud copy and history of this sync group are deleted. \
                     Settings sync turns off on this device; your local settings stay in place. \
                     The other devices of this group ask before they sync again, \
                     and upload their settings again if you accept there.",
                ),
                confirm: "Erase",
            },
            SyncedSettingsErasureScope::Account => Confirmation {
                message: String::from("Erase all your cloud copies?"),
                detail: String::from(
                    "The cloud copies and history of every sync group on your account are deleted. \
                     Settings sync turns off on this device; your local settings stay in place. \
                     Your other devices ask before they sync again, \
                     and upload their settings again if you accept there.",
                ),
                confirm: "Erase All",
            },
        };
        self.run_operation(Some(confirmation), window, cx, move |engine, cx| {
            engine.erase_cloud_data(scope, account_id, expected_group_id, expected_device_id, cx)
        });
    }

    fn set_enabled(&mut self, enabled: bool, window: &mut Window, cx: &mut Context<Self>) {
        if enabled && !cx.has_flag::<SettingsSyncFeatureFlag>() {
            return;
        }
        self.run_operation(None, window, cx, move |_, cx| {
            set_sync_enabled(enabled, <dyn Fs>::global(cx), cx)
        });
    }

    fn retry(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.operation_in_flight {
            return;
        }
        let feature_enabled = cx.has_flag::<SettingsSyncFeatureFlag>();
        let activity = self.engine.read(cx).activity(cx);
        let can_retry_sync = activity == SyncActivity::Failing
            || activity == SyncActivity::Paused(PauseReason::RepeatedConflicts)
            || activity == SyncActivity::Paused(PauseReason::PendingPushLimit);
        if feature_enabled && can_retry_sync {
            self.engine.update(cx, |engine, cx| engine.retry(cx));
        }
        if self.hosts_load_error.is_some() && !self.hosts_loading {
            self.reload_hosts(window, cx);
        }
        if self.history_load_error.is_some() && !self.history_loading {
            self.reload_history(window, cx);
        }
    }

    fn reset_and_reconcile(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.run_operation(None, window, cx, |engine, cx| {
            engine.reset_pending_pushes_and_reconcile(cx)
        });
    }

    fn render_status(&self, feature_enabled: bool, cx: &mut Context<Self>) -> Section {
        let engine = self.engine.read(cx);
        let last_error = engine.status().last_error.clone();
        let activity = engine.activity(cx);
        let has_pending_decision = engine.pending_decision().is_some();
        let group_id = self.current_group_id(cx);
        let server_version = engine
            .state()
            .and_then(|state| state.base.as_ref())
            .map(|base| base.server_version);
        let enabled = activity != SyncActivity::Off;
        let can_retry = activity == SyncActivity::Failing
            || activity == SyncActivity::Paused(PauseReason::RepeatedConflicts)
            || activity == SyncActivity::Paused(PauseReason::PendingPushLimit);
        let show_reset =
            feature_enabled && activity == SyncActivity::Paused(PauseReason::PendingPushLimit);
        let has_load_error = self.hosts_load_error.is_some() || self.history_load_error.is_some();
        let live_updates_unavailable =
            activity == SyncActivity::On && !engine.is_websocket_connected();
        let state = match activity {
            SyncActivity::Off => "Off",
            SyncActivity::FeatureUnavailable => "Not available for this account yet",
            SyncActivity::SignedOut => "Waiting for sign-in",
            SyncActivity::Paused(PauseReason::UnverifiableApply) => {
                "Paused, fix settings.json to resume"
            }
            SyncActivity::Paused(PauseReason::RepeatedConflicts) => {
                "Paused after repeated remote changes"
            }
            SyncActivity::Paused(PauseReason::PendingPushLimit) => {
                "Paused, too many unresolved uploads"
            }
            SyncActivity::WaitingForDecision => "Waiting for your choice",
            SyncActivity::Failing => "Failing, see the last error",
            SyncActivity::On => "On",
        };
        let last_synced = engine
            .last_synced_at()
            .map(|time| format_timestamp(OffsetDateTime::from(time)))
            .unwrap_or_else(|| String::from("Not since Zed started"));
        let version = server_version
            .map(|version| version.to_string())
            .unwrap_or_else(|| String::from("Unknown"));
        let hosts = self.hosts_for_current_account(cx);
        let sync_group = match (&group_id, hosts) {
            (None, _) => String::from("None"),
            (Some(group_id), Some(hosts)) => hosts_by_group(&hosts.hosts)
                .get(group_id.as_str())
                .map_or_else(
                    || String::from("Joined"),
                    |group_hosts| group_label(group_hosts),
                ),
            (Some(_), None) => String::from(unavailable_text(self.hosts_loading)),
        };
        let can_retry_hosts = self.hosts_load_error.is_some() && !self.hosts_loading;
        let can_retry_history = self.history_load_error.is_some() && !self.history_loading;
        let retry_disabled = self.operation_in_flight
            || !((feature_enabled && can_retry) || can_retry_hosts || can_retry_history);
        let show_toggle = feature_enabled || enabled;
        let show_retry = (feature_enabled && can_retry) || has_load_error;
        let show_pending_decision = feature_enabled && has_pending_decision;
        let show_buttons = show_toggle || show_retry || show_reset || show_pending_decision;
        Section::new()
            .header(SectionHeader::new("Status"))
            .child(render_property("Settings sync", state))
            .when(!feature_enabled, |section| {
                section.child(
                    div()
                        .debug_selector(|| String::from("settings-sync-feature-disabled"))
                        .child(muted_label(
                            "Settings Sync is currently disabled for this account.",
                        )),
                )
            })
            .when(live_updates_unavailable, |section| {
                section.child(
                    div()
                        .debug_selector(|| String::from("settings-sync-live-updates-unavailable"))
                        .child(muted_label(
                            "Live updates unavailable; checking periodically.",
                        )),
                )
            })
            .when(feature_enabled, |section| {
                section
                    .child(render_property("Last synced", last_synced))
                    .child(render_property("Cloud version", version))
            })
            .when(feature_enabled || group_id.is_some(), |section| {
                section.child(render_property("Sync group", sync_group))
            })
            .when_some(last_error.filter(|_| feature_enabled), |section, error| {
                section.child(render_property("Last error", error))
            })
            .when(show_buttons, |section| {
                section.child(
                    h_flex()
                        .debug_selector(|| String::from("settings-sync-status-buttons"))
                        .flex_wrap()
                        .gap_2()
                        .when(show_toggle, |buttons| {
                            buttons.child(sync_button(
                                "settings-sync-toggle",
                                if enabled {
                                    "Turn Off Settings Sync"
                                } else {
                                    "Turn On Settings Sync"
                                },
                                ButtonStyle::Outlined,
                                self.operation_in_flight,
                                cx,
                                move |modal, window, cx| modal.set_enabled(!enabled, window, cx),
                            ))
                        })
                        .when(show_retry, |buttons| {
                            buttons.child(sync_button(
                                "settings-sync-retry",
                                "Retry",
                                ButtonStyle::Filled,
                                retry_disabled,
                                cx,
                                |modal, window, cx| modal.retry(window, cx),
                            ))
                        })
                        .when(show_reset, |buttons| {
                            buttons.child(sync_button(
                                "settings-sync-reset-reconcile",
                                "Reset & Reconcile",
                                ButtonStyle::Outlined,
                                self.operation_in_flight,
                                cx,
                                |modal, window, cx| modal.reset_and_reconcile(window, cx),
                            ))
                        })
                        .when(show_pending_decision, |buttons| {
                            buttons.child(sync_button(
                                "settings-sync-review-decision",
                                "Review Pending Choice",
                                ButtonStyle::Filled,
                                self.operation_in_flight,
                                cx,
                                |modal, window, cx| {
                                    open_decision_modal(
                                        modal.engine.clone(),
                                        Some(window.window_handle()),
                                        cx,
                                    )
                                },
                            ))
                        }),
                )
            })
    }

    fn render_conflicts(&self, cx: &mut Context<Self>) -> Option<Section> {
        let batch = self.engine.read(cx).recent_conflicts()?.clone();
        if batch.conflicts.is_empty() {
            return None;
        }
        let disabled = self.operation_in_flight;
        let all_paths = batch
            .conflicts
            .iter()
            .map(|conflict| conflict.path.clone())
            .collect::<Vec<_>>();
        let mut list = v_flex()
            .id("settings-sync-conflicts-list")
            .debug_selector(|| String::from("settings-sync-conflicts-list"))
            .max_h(rems(16.))
            .overflow_y_scroll()
            .track_scroll(&self.conflicts_scroll_handle)
            .gap_2();
        for (index, conflict) in batch.conflicts.iter().enumerate() {
            let path = conflict.path.clone();
            let path_string = conflict.path.to_string();
            let attribution = conflict
                .changed_by
                .as_ref()
                .map(|host| format!("Changed on {host}"));
            let kept = format_optional_value(conflict.remote.as_ref(), "removed");
            let local = format_optional_value(conflict.local.as_ref(), "unset");
            list = list.child(
                v_flex()
                    .min_w_0()
                    .w_full()
                    .gap_1()
                    .p_2()
                    .rounded_sm()
                    .border_1()
                    .border_color(cx.theme().colors().border_variant)
                    .debug_selector(move || format!("settings-sync-conflict-{index}"))
                    .child(
                        h_flex()
                            .justify_between()
                            .gap_2()
                            .child(
                                v_flex()
                                    .min_w_0()
                                    .child(
                                        Label::new(path_string)
                                            .size(LabelSize::Small)
                                            .buffer_font(cx),
                                    )
                                    .when_some(attribution, |column, text| {
                                        column.child(muted_label(text))
                                    }),
                            )
                            .child(small_button(
                                ("settings-sync-use-mine", index),
                                "Use Mine",
                                disabled,
                                cx,
                                move |modal, window, cx| {
                                    let path = path.clone();
                                    modal.run_operation(None, window, cx, move |engine, cx| {
                                        engine.revert_conflicts(&[path], cx)
                                    });
                                },
                            )),
                    )
                    .child(muted_label("Cloud value (kept):"))
                    .child(Label::new(kept).size(LabelSize::Small).buffer_font(cx))
                    .child(muted_label("This device's value:"))
                    .child(Label::new(local).size(LabelSize::Small).buffer_font(cx)),
            );
        }
        let mut section = Section::new()
            .header(SectionHeader::new("Recent Conflicts"))
            .child(list);
        if all_paths.len() > 1 {
            section = section.child(h_flex().child(small_button(
                "settings-sync-use-mine-all",
                "Use Mine for All",
                disabled,
                cx,
                move |modal, window, cx| {
                    let all_paths = all_paths.clone();
                    modal.run_operation(None, window, cx, move |engine, cx| {
                        engine.revert_conflicts(&all_paths, cx)
                    });
                },
            )));
        }
        Some(section)
    }

    fn render_devices(&self, this_system_id: Option<&str>, cx: &mut Context<Self>) -> Section {
        let section = Section::new().header(SectionHeader::new("Devices"));
        let Some(hosts) = self.hosts_for_current_account(cx).map(|hosts| &hosts.hosts) else {
            return section.child(muted_label(unavailable_text(self.hosts_loading)));
        };
        if hosts.is_empty() {
            return section.child(muted_label("No devices sync settings yet."));
        }
        let this_group = hosts
            .iter()
            .find(|host| Some(host.system_id.as_str()) == this_system_id)
            .map(|host| host.group_id.as_str());
        let move_choices = this_group
            .map(|group_id| {
                build_group_choices(
                    hosts,
                    Some(group_id),
                    "Move to",
                    "Move to a New Sync Group",
                    "Move this device to a new sync group?",
                )
            })
            .unwrap_or_default();
        let mut other_groups = 0;
        let groups = hosts_by_group(hosts)
            .into_iter()
            .map(|(group_id, group_hosts)| {
                let number = (this_group != Some(group_id)).then(|| {
                    other_groups += 1;
                    other_groups
                });
                (number, group_hosts)
            })
            .collect::<Vec<_>>();
        let mut section = section;
        let mut host_index = 0;
        for (number, group_hosts) in groups {
            let heading = match number {
                Some(number) => format!("Other sync group {number}"),
                None => String::from("This device's sync group"),
            };
            section = section.child(muted_label(heading).mt_1());
            for host in group_hosts {
                section = section.child(self.render_host(
                    host_index,
                    host,
                    this_system_id,
                    &move_choices,
                    cx,
                ));
                host_index += 1;
            }
        }
        section
    }

    fn render_host(
        &self,
        index: usize,
        host: &SyncedSettingsHost,
        this_system_id: Option<&str>,
        move_choices: &[GroupChoice],
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let is_this_device = this_system_id == Some(host.system_id.as_str());
        let label = &host.label;
        let name = if is_this_device {
            format!("{label} (this device)")
        } else {
            label.clone()
        };
        let last_synced = capitalize(&format_last_synced(host.last_synced_at.as_ref()));
        let details = match host.last_synced_version {
            Some(version) => format!("{last_synced}, version {version}"),
            None => last_synced,
        };
        let disabled = self.operation_in_flight || self.hosts_loading;
        let move_disabled = disabled || self.engine.read(cx).membership_change_in_flight();

        let row = h_flex()
            .justify_between()
            .gap_2()
            .child(
                v_flex()
                    .min_w_0()
                    .child(Label::new(name).size(LabelSize::Small))
                    .child(
                        Label::new(details)
                            .size(LabelSize::XSmall)
                            .color(Color::Muted),
                    ),
            )
            .when(!is_this_device, |row| {
                let host = host.clone();
                row.child(small_button(
                    ("settings-sync-remove-host", index),
                    "Remove",
                    disabled,
                    cx,
                    move |modal, window, cx| modal.remove_host(host.clone(), window, cx),
                ))
            });
        v_flex()
            .gap_1()
            .py_1()
            .child(row)
            .when(is_this_device, |container| {
                let label_focus_handle = self.label_editor.focus_handle(cx);
                container
                    .child(
                        h_flex()
                            .gap_2()
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .px_2()
                                    .py_1()
                                    .rounded_sm()
                                    .border_1()
                                    .border_color(cx.theme().colors().border)
                                    .track_focus(&label_focus_handle)
                                    .focus(|style| {
                                        style.border_color(cx.theme().colors().border_focused)
                                    })
                                    .child(self.label_editor.clone()),
                            )
                            .child(small_button(
                                "settings-sync-rename-device",
                                "Rename",
                                disabled,
                                cx,
                                |modal, window, cx| modal.rename_this_device(window, cx),
                            )),
                    )
                    .child(
                        v_flex()
                            .gap_1()
                            .child(muted_label("Move this device"))
                            .child(render_group_choices(
                                "settings-sync-move-this-device",
                                move_choices,
                                move_disabled,
                                cx,
                                |modal, choice, window, cx| {
                                    modal.move_this_device(choice, window, cx)
                                },
                            )),
                    )
            })
            .into_any_element()
    }

    fn render_history(&self, cx: &mut Context<Self>) -> Section {
        let section = Section::new().header(SectionHeader::new("Recent History"));
        let Some(history_state) = self.history_for_current_account(cx) else {
            return section.child(muted_label(unavailable_text(self.history_loading)));
        };
        let history = &history_state.revisions;
        if history.is_empty() {
            return section.child(muted_label("No synced versions yet."));
        }
        let disabled = !self.can_restore_history(cx);
        let mut section = section;
        for (index, revision) in history.iter().enumerate() {
            let version = revision.version;
            let time = format_cloud_timestamp(&revision.created_at);
            section = section.child(
                h_flex()
                    .justify_between()
                    .gap_2()
                    .child(
                        Label::new(format!("Version {version}, {time}"))
                            .size(LabelSize::Small)
                            .truncate(),
                    )
                    .child(small_button(
                        ("settings-sync-restore", index),
                        "Restore",
                        disabled,
                        cx,
                        move |modal, window, cx| modal.restore_revision(version, window, cx),
                    )),
            );
        }
        section
    }

    fn render_erase(&self, signed_in: bool, has_group: bool, cx: &mut Context<Self>) -> Section {
        let group_erase_disabled =
            self.operation_in_flight || self.hosts_loading || self.hosts_load_error.is_some();
        let account_erase_disabled = self.operation_in_flight;
        let section = Section::new().header(SectionHeader::new("Cloud Data"));
        if !signed_in {
            return section.child(muted_label("Sign in to Zed to erase cloud copies."));
        }
        section.child(
            h_flex()
                .flex_wrap()
                .gap_2()
                .when(has_group, |buttons| {
                    buttons.child(
                        div()
                            .debug_selector(|| String::from("settings-sync-erase-group"))
                            .child(
                                sync_button(
                                    "settings-sync-erase-group",
                                    "Erase This Group's Cloud Copy",
                                    ButtonStyle::Outlined,
                                    group_erase_disabled,
                                    cx,
                                    |modal, window, cx| {
                                        modal.erase(SyncedSettingsErasureScope::Group, window, cx)
                                    },
                                )
                                .color(Color::Error),
                            ),
                    )
                })
                .child(
                    div()
                        .debug_selector(|| String::from("settings-sync-erase-account"))
                        .child(
                            sync_button(
                                "settings-sync-erase-account",
                                "Erase All My Cloud Copies",
                                ButtonStyle::Outlined,
                                account_erase_disabled,
                                cx,
                                |modal, window, cx| {
                                    modal.erase(SyncedSettingsErasureScope::Account, window, cx)
                                },
                            )
                            .color(Color::Error),
                        ),
                ),
        )
    }
}

impl EventEmitter<DismissEvent> for SettingsSyncStatusModal {}

impl Focusable for SettingsSyncStatusModal {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl ModalView for SettingsSyncStatusModal {}

impl Render for SettingsSyncStatusModal {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let feature_enabled = cx.has_flag::<SettingsSyncFeatureFlag>();
        let signed_in = self.engine.read(cx).account_id().is_some();
        let this_system_id = self.engine.read(cx).this_system_id();
        let has_group = self.current_group_id(cx).is_some();
        let errors = self
            .operation_error
            .iter()
            .chain(self.hosts_load_error.iter())
            .chain(self.history_load_error.iter())
            .cloned();
        let busy = self.hosts_loading || self.history_loading || self.operation_in_flight;

        modal_shell("settings-sync-status-modal", rems(40.), window, cx)
            .key_context("SettingsSyncStatusModal")
            .track_focus(&self.focus_handle)
            .on_action(cx.listener(Self::cancel))
            .on_action(cx.listener(Self::confirm))
            .child(
                ModalHeader::new()
                    .headline("Settings Sync")
                    .show_dismiss_button(true),
            )
            .child(
                modal_body("settings-sync-status-body", &self.scroll_handle, cx)
                    .child(self.render_status(feature_enabled, cx))
                    .when(feature_enabled, |body| {
                        body.children(self.render_conflicts(cx))
                            .child(self.render_devices(this_system_id.as_deref(), cx))
                            .child(self.render_history(cx))
                    })
                    .child(self.render_erase(signed_in, has_group, cx))
                    .child(Section::new().child(render_exclusions(&self.exclusions))),
            )
            .children(render_errors(errors, cx))
            .child(ModalFooter::new().end_slot::<Label>(busy.then(|| muted_label("Working…"))))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use cloud_api_client::SyncedSettings;
    use futures::channel::oneshot;
    use gpui::{Modifiers, TestAppContext, VisualTestContext, size};
    use serde_json::{Map, Value, json};
    use settings_sync::{FakeSettingsSyncBackend, FakeSettingsSyncServer};

    use super::*;
    use crate::zed::settings_sync_notifications::tests::{
        add_workspace, has_notification, init_test, read_settings, settle, turn_sync_on,
        write_settings,
    };

    #[gpui::test]
    async fn test_consent_acceptance_and_failed_turn_off_second_cancel_dismisses(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server, cx).await;
        let account_id = engine.read_with(cx, |engine, _| engine.account_id().unwrap());
        let (workspace, cx) = add_workspace(&fs, cx).await;
        cx.simulate_resize(size(px(1100.), px(640.)));

        turn_sync_on(cx).await;
        assert_eq!(
            shown_decision(&workspace, cx),
            Some(PendingDecision::Consent { account_id })
        );
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert!(cx.debug_bounds(CONSENT_SYSTEM_ID_DISCLOSURE).is_some());
        assert!(cx.debug_bounds("settings-sync-exclusions").is_some());

        fs.set_write_error(paths::settings_file(), Some("permission denied"));
        let cancel_bounds = cx.debug_bounds("settings-sync-consent-cancel").unwrap();
        cx.simulate_click(cancel_bounds.center(), Modifiers::none());
        settle(cx);
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                decision_modal(&workspace, cx).read_with(cx, |modal, _| (
                    modal.error.is_some(),
                    modal.turn_off_failed
                )),
            ),
            (Some(PendingDecision::Consent { account_id }), (true, true))
        );

        cx.update(|window, cx| window.draw(cx).clear(cx));
        let cancel_bounds = cx.debug_bounds("settings-sync-consent-cancel").unwrap();
        cx.simulate_click(cancel_bounds.center(), Modifiers::none());
        settle(cx);
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                has_notification::<SettingsSyncDecisionNotification>(&workspace, cx),
            ),
            (None, true)
        );

        fs.set_write_error(paths::settings_file(), None);
        cx.update(|window, cx| {
            open_decision_modal(engine.clone(), Some(window.window_handle()), cx);
        });
        settle(cx);
        decision_modal(&workspace, cx).update(cx, |modal, cx| modal.accept_consent(cx));
        settle(cx);
        assert_eq!(
            (
                shown_decision(&workspace, cx),
                engine.read_with(cx, |engine, cx| engine.activity(cx)),
            ),
            (None, SyncActivity::On)
        );
    }

    #[gpui::test]
    async fn test_join_group_picker_and_first_sync_complete_untruncated_preview(
        cx: &mut TestAppContext,
    ) {
        let backend = Arc::new(FakeSettingsSyncBackend::default());
        let existing_device = FakeSettingsSyncServer::in_group(backend.clone(), "existing-group");
        let long_remote_value = "r".repeat(140);
        let long_local_value = "l".repeat(140);
        let mut remote_languages = Map::new();
        for index in 0..210 {
            remote_languages.insert(
                format!("lang_{index:03}"),
                json!({ "tab_size": (index % 8) + 1 }),
            );
        }
        existing_device.set_doc(SyncedSettings {
            version: 1,
            schema_epoch: 1,
            doc: json!({
                "theme": long_remote_value,
                "languages": Value::Object(remote_languages),
            }),
            updated_by_system_id: String::from("existing-device"),
            provenance: BTreeMap::new(),
            last_redaction_version: 0,
            tombstone_floor_version: 0,
        });

        let server = FakeSettingsSyncServer::unregistered(backend);
        let (fs, _engine) = init_test(server.clone(), cx).await;
        write_settings(&fs, json!({ "theme": long_local_value })).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        cx.simulate_resize(size(px(1100.), px(720.)));

        turn_sync_on(cx).await;
        decision_modal(&workspace, cx).update(cx, |modal, cx| modal.accept_consent(cx));
        settle(cx);
        assert!(matches!(
            shown_decision(&workspace, cx),
            Some(PendingDecision::JoinGroup { .. })
        ));

        decision_modal(&workspace, cx).update(cx, |modal, cx| {
            modal.join_group(
                SyncedSettingsGroupTarget::Existing {
                    group_id: String::from("existing-group"),
                },
                cx,
            );
        });
        settle(cx);
        assert!(matches!(
            shown_decision(&workspace, cx),
            Some(PendingDecision::FirstSync(_))
        ));

        let (local_change_count, has_full_remote_line) =
            decision_modal(&workspace, cx).read_with(cx, |modal, _| {
                let option = modal
                    .first_sync_options
                    .iter()
                    .find(|option| option.choice == FirstSyncChoice::ReplaceLocal)
                    .unwrap();
                let expected_theme_change =
                    format!("change /theme: \"{long_local_value}\" → \"{long_remote_value}\"");
                let has_exact_line = option
                    .local_changes
                    .iter()
                    .any(|line| line.as_ref() == expected_theme_change);
                (option.local_changes.len(), has_exact_line)
            });
        assert_eq!(local_change_count, 211);
        assert!(has_full_remote_line);

        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert!(
            cx.debug_bounds("settings-sync-first-sync-preview")
                .is_some()
        );

        decision_modal(&workspace, cx).update(cx, |modal, cx| {
            modal.select_first_sync_choice(FirstSyncChoice::ReplaceLocal, cx);
            modal.choose_first_sync(FirstSyncChoice::ReplaceLocal, cx);
        });
        settle(cx);

        assert_eq!(
            (
                shown_decision(&workspace, cx),
                server.group_id(),
                read_settings(&fs).await["theme"].as_str().map(String::from),
            ),
            (
                None,
                Some(String::from("existing-group")),
                Some(long_remote_value)
            )
        );
    }

    #[gpui::test]
    async fn test_status_modal_reconnect_invalidates_cached_and_in_flight_metadata(
        cx: &mut TestAppContext,
    ) {
        let backend = Arc::new(FakeSettingsSyncBackend::default());
        let server = FakeSettingsSyncServer::in_group(backend.clone(), "group-a");
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        cx.simulate_resize(size(px(1100.), px(720.)));
        enable_and_consent(&workspace, cx).await;

        let modal = open_status_modal(&workspace, cx);
        assert_eq!(open_status_modal(&workspace, cx), modal);
        let initial_history_calls = backend.list_history_calls();
        assert_eq!(
            modal.read_with(cx, |modal, _| (
                modal.hosts.as_ref().map(|hosts| hosts.hosts.len()),
                modal.hosts_loaded_for.is_some(),
                modal.history_loaded_for.is_some(),
            )),
            (Some(1), true, true)
        );

        server.set_websocket_connected(false);
        settle(cx);
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert!(
            cx.debug_bounds("settings-sync-live-updates-unavailable")
                .is_some()
        );

        let _second_device = FakeSettingsSyncServer::in_group(backend.clone(), "group-b");
        server.set_websocket_connected(true);
        settle(cx);
        let history_calls_after_first_reconnect = backend.list_history_calls();
        assert_eq!(
            modal.read_with(cx, |modal, _| (
                modal.hosts.as_ref().map(|hosts| hosts.hosts.len()),
                modal.hosts_loading,
                modal.history_loading,
            )),
            (Some(2), false, false)
        );
        assert!(history_calls_after_first_reconnect > initial_history_calls);

        server.set_websocket_connected(false);
        settle(cx);
        let hosts_cancelled = Arc::new(AtomicBool::new(false));
        let history_cancelled = Arc::new(AtomicBool::new(false));
        let (_hosts_tx, hosts_rx) = oneshot::channel::<()>();
        let (_history_tx, history_rx) = oneshot::channel::<()>();
        modal.update(cx, |modal, cx| {
            modal.hosts_loading = true;
            modal.history_loading = true;
            modal.hosts_loaded_for = None;
            modal.history_loaded_for = None;
            let hosts_flag = hosts_cancelled.clone();
            modal.hosts_task = cx.background_spawn(async move {
                let _guard = DropFlag(hosts_flag);
                hosts_rx.await.ok();
            });
            let history_flag = history_cancelled.clone();
            modal.history_task = cx.background_spawn(async move {
                let _guard = DropFlag(history_flag);
                history_rx.await.ok();
            });
        });
        cx.run_until_parked();

        let _third_device = FakeSettingsSyncServer::in_group(backend.clone(), "group-c");
        server.set_websocket_connected(true);
        settle(cx);
        assert_eq!(
            (
                hosts_cancelled.load(Ordering::SeqCst),
                history_cancelled.load(Ordering::SeqCst),
                modal.read_with(cx, |modal, _| (
                    modal.hosts.as_ref().map(|hosts| hosts.hosts.len()),
                    modal.hosts_loading,
                    modal.history_loading,
                )),
                engine.read_with(cx, |engine, cx| engine.activity(cx)),
            ),
            (true, true, (Some(3), false, false), SyncActivity::On)
        );
        assert!(backend.list_history_calls() > history_calls_after_first_reconnect);
    }

    #[gpui::test]
    async fn test_status_modal_rename_move_this_device_and_evict_host(cx: &mut TestAppContext) {
        let backend = Arc::new(FakeSettingsSyncBackend::default());
        let server = FakeSettingsSyncServer::in_group(backend.clone(), "group-a");
        let peer_in_group_a = FakeSettingsSyncServer::in_group(backend.clone(), "group-a");
        let _device_in_group_b = FakeSettingsSyncServer::in_group(backend.clone(), "group-b");
        let (fs, _engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        cx.simulate_resize(size(px(1100.), px(720.)));
        enable_and_consent(&workspace, cx).await;

        let modal = open_status_modal(&workspace, cx);
        let history_calls_before_rename = backend.list_history_calls();

        modal.update_in(cx, |modal, window, cx| {
            modal.label_editor.update(cx, |editor, cx| {
                editor.set_text("  Work Laptop  ", window, cx);
            });
            modal.rename_this_device(window, cx);
        });
        settle(cx);

        assert_eq!(
            (
                modal.read_with(cx, |modal, cx| (
                    modal.this_host(cx).map(|host| host.label.clone()),
                    modal.label_editor.read(cx).text(cx),
                )),
                backend.list_history_calls(),
            ),
            (
                (
                    Some(String::from("Work Laptop")),
                    String::from("Work Laptop")
                ),
                history_calls_before_rename,
            )
        );

        let peer_host = modal.read_with(cx, |modal, cx| {
            let this_system_id = modal.engine.read(cx).this_system_id().unwrap();
            modal
                .hosts_for_current_account(cx)
                .unwrap()
                .hosts
                .iter()
                .find(|host| host.group_id == "group-a" && host.system_id != this_system_id)
                .cloned()
                .unwrap()
        });
        let removed_system_id = peer_host.system_id.clone();
        modal.update_in(cx, |modal, window, cx| {
            modal.remove_host(peer_host, window, cx);
        });
        answer_prompt("Remove", cx);
        assert_eq!(
            (
                peer_in_group_a.group_id(),
                modal.read_with(cx, |modal, cx| {
                    modal
                        .hosts_for_current_account(cx)
                        .unwrap()
                        .hosts
                        .iter()
                        .any(|host| host.system_id == removed_system_id)
                }),
            ),
            (None, false)
        );

        let move_to_group_b = modal.read_with(cx, |modal, cx| {
            let hosts = &modal.hosts_for_current_account(cx).unwrap().hosts;
            build_group_choices(
                hosts,
                Some("group-a"),
                "Move to",
                "Move to a New Sync Group",
                "Move this device to a new sync group?",
            )
            .into_iter()
            .find(|choice| {
                choice.target
                    == SyncedSettingsGroupTarget::Existing {
                        group_id: String::from("group-b"),
                    }
            })
            .unwrap()
        });
        modal.update_in(cx, |modal, window, cx| {
            modal.move_this_device(move_to_group_b, window, cx);
        });
        answer_prompt("Move", cx);
        assert_eq!(server.group_id(), Some(String::from("group-b")));
    }

    #[gpui::test]
    async fn test_status_modal_conflicts_history_restore_and_cloud_erasure(
        cx: &mut TestAppContext,
    ) {
        let server = FakeSettingsSyncServer::new();
        let (fs, engine) = init_test(server.clone(), cx).await;
        let (workspace, cx) = add_workspace(&fs, cx).await;
        cx.simulate_resize(size(px(1100.), px(720.)));
        enable_and_consent(&workspace, cx).await;
        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 4 }),
        )
        .await;
        settle(cx);
        let tab_size_4_version = server.doc().unwrap().version;
        assert_eq!(tab_size_4_version, 2);

        write_settings(
            &fs,
            json!({ "settings_sync": { "enabled": true }, "tab_size": 6 }),
        )
        .await;
        settle(cx);
        assert_eq!(server.doc().unwrap().version, 3);

        let long_remote = "c".repeat(120);
        let long_local = "m".repeat(120);
        let synced = server.doc().unwrap();
        server.set_doc(SyncedSettings {
            version: synced.version + 1,
            doc: json!({ "tab_size": 8, "theme": long_remote }),
            updated_by_system_id: String::from("other-host"),
            ..synced
        });
        write_settings(
            &fs,
            json!({
                "settings_sync": { "enabled": true },
                "tab_size": 2,
                "theme": long_local,
            }),
        )
        .await;
        settle(cx);

        let modal = open_status_modal(&workspace, cx);
        cx.update(|window, cx| window.draw(cx).clear(cx));
        assert_eq!(
            (
                cx.debug_bounds("settings-sync-conflicts-list").is_some(),
                cx.debug_bounds("settings-sync-conflict-0").is_some(),
                cx.debug_bounds("settings-sync-conflict-1").is_some(),
            ),
            (true, true, true)
        );
        let formatted_theme_conflict = engine.read_with(cx, |engine, _| {
            let conflict = engine
                .recent_conflicts()
                .unwrap()
                .conflicts
                .iter()
                .find(|conflict| conflict.path.to_string() == "/theme")
                .unwrap();
            format_conflict(conflict)
        });
        assert_eq!(
            formatted_theme_conflict,
            format!("kept \"{long_remote}\"; yours was \"{long_local}\"")
        );

        modal.update_in(cx, |modal, window, cx| {
            let paths = modal
                .engine
                .read(cx)
                .recent_conflicts()
                .unwrap()
                .conflicts
                .iter()
                .map(|conflict| conflict.path.clone())
                .collect::<Vec<_>>();
            modal.run_operation(None, window, cx, move |engine, cx| {
                engine.revert_conflicts(&paths, cx)
            });
        });
        settle(cx);
        assert_eq!(
            (
                engine.read_with(cx, |engine, _| engine.recent_conflicts().is_none()),
                read_settings(&fs).await["tab_size"].clone(),
                read_settings(&fs).await["theme"].as_str().map(String::from),
            ),
            (true, json!(2), Some(long_local))
        );

        modal.update_in(cx, |modal, window, cx| {
            modal.restore_revision(tab_size_4_version, window, cx);
        });
        answer_prompt("Restore", cx);
        assert_eq!(read_settings(&fs).await["tab_size"], json!(4));

        modal.update_in(cx, |modal, window, cx| {
            modal.erase(SyncedSettingsErasureScope::Group, window, cx);
        });
        answer_prompt("Erase", cx);
        assert_eq!(
            (
                engine.read_with(cx, |engine, cx| engine.activity(cx)),
                server.doc().is_none(),
            ),
            (SyncActivity::Off, true)
        );

        modal.update_in(cx, |modal, window, cx| {
            modal.erase(SyncedSettingsErasureScope::Account, window, cx);
        });
        answer_prompt("Erase All", cx);
        assert_eq!(
            (
                engine.read_with(cx, |engine, cx| engine.activity(cx)),
                server.group_id(),
            ),
            (SyncActivity::Off, None)
        );
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn shown_decision(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Option<PendingDecision> {
        workspace
            .read_with(cx, |workspace, cx| {
                workspace
                    .active_modal::<SettingsSyncDecisionModal>(cx)
                    .map(|modal| modal.read(cx).decision.clone())
            })
            .flatten()
    }

    fn decision_modal(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Entity<SettingsSyncDecisionModal> {
        workspace
            .read_with(cx, |workspace, cx| {
                workspace.active_modal::<SettingsSyncDecisionModal>(cx)
            })
            .unwrap()
    }

    async fn enable_and_consent(workspace: &Entity<Workspace>, cx: &mut VisualTestContext) {
        turn_sync_on(cx).await;
        decision_modal(workspace, cx).update(cx, |modal, cx| modal.accept_consent(cx));
        settle(cx);
    }

    fn open_status_modal(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Entity<SettingsSyncStatusModal> {
        workspace.update_in(cx, SettingsSyncStatusModal::open);
        settle(cx);
        workspace
            .read_with(cx, |workspace, cx| {
                workspace.active_modal::<SettingsSyncStatusModal>(cx)
            })
            .unwrap()
    }

    fn answer_prompt(answer: &str, cx: &mut VisualTestContext) {
        cx.run_until_parked();
        cx.simulate_prompt_answer(answer);
        settle(cx);
    }
}
