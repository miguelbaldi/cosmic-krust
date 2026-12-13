// SPDX-License-Identifier: GPL-3.0-or-later

//! UI layer built on libcosmic widgets.
//!
//! Screens are driven by [`crate::app::AppModel`]; background work lives in
//! [`crate::backend`] and reports progress through
//! [`crate::backend::tasks::TASK_EVENTS`].

pub mod cache_manager_dialog;
pub mod cache_settings_dialog;
pub mod connection_dialog;
pub mod connections;
pub mod create_topic_dialog;
pub mod dialogs;
pub mod message_viewer;
pub mod messages;
pub mod send_dialog;
pub mod settings_dialog;
pub mod status_bar;
pub mod task_manager;
pub mod topics;