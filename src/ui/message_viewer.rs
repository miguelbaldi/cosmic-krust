// Copyright (c) 2024, Miguel A. Baldi Hörlle <miguel@baldi.dev>. All rights reserved. Use of
// this source code is governed by the GPL-3.0 license that can be
// found in the COPYING file.

//! Message viewer: a Value / Header segmented control over the selected
//! message. The value pane is read-only monospace text (JSON is pretty-printed);
//! the header pane lists headers with a copy button.

use cosmic::iced::Length;
use cosmic::widget::{self};
use cosmic::Element;
use cosmic::theme;

use crate::app::Message;
use crate::fl;
use crate::ui::messages::MessagesTabState;

/// The viewer pane currently shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewerMode {
    /// The message value.
    Value,
    /// The message headers.
    Header,
}

/// Pretty-print a JSON value if possible, else return it unchanged.
fn pretty_value(value: &str) -> String {
    serde_json::from_str::<serde_json::Value>(value)
        .ok()
        .and_then(|value| serde_json::to_string_pretty(&value).ok())
        .unwrap_or_else(|| value.to_string())
}

/// Build the viewer for the active messages tab.
pub fn view(state: &MessagesTabState) -> Element<'_, Message> {
    let spacing = cosmic::theme::spacing();
    let mode = state
        .viewer_tabs
        .active_data::<ViewerMode>()
        .copied()
        .unwrap_or(ViewerMode::Value);

    let segments = widget::segmented_button::horizontal(&state.viewer_tabs)
        .style(theme::SegmentedButton::NavBar)
        .button_height(32)
        .button_padding([16, 10, 16, 10])
        .button_spacing(8)
        .spacing(8)
        .on_activate(Message::MessagesViewerMode);

    let content: Element<Message> = match mode {
        ViewerMode::Value => match state.viewer.as_ref() {
            Some(row) => widget::text::monotext(pretty_value(&row.message.value)).into(),
            None => widget::text::caption(fl!("no-message-selected")).into(),
        },
        ViewerMode::Header => header_pane(state),
    };

    widget::column::with_capacity(2)
        .spacing(spacing.space_xs)
        .push(segments)
        .push(widget::scrollable(content).height(Length::Fill))
        .height(Length::FillPortion(2))
        .width(Length::Fill)
        .into()
}

/// The headers pane: a list of `key: value` rows plus a copy button.
fn header_pane(state: &MessagesTabState) -> Element<'_, Message> {
    let spacing = cosmic::theme::spacing();
    let mut column = widget::column::with_capacity(8).spacing(spacing.space_xs);

    match state.viewer.as_ref() {
        Some(row) if !row.message.headers.is_empty() => {
            for header in &row.message.headers {
                column = column.push(widget::text(format!(
                    "{}: {}",
                    header.key,
                    header.value.as_deref().unwrap_or("")
                )));
            }
            column = column
                .push(widget::space().height(spacing.space_s))
                .push(
                    widget::button::standard(fl!("copy-headers"))
                        .on_press(Message::MessagesViewerCopyHeaders),
                );
        }
        Some(_) => {
            column = column.push(widget::text::caption(fl!("no-headers")));
        }
        None => {
            column = column.push(widget::text::caption(fl!("no-message-selected")));
        }
    }

    column.into()
}
