//! Hide a window without destroying it and show it again with its state intact.
//!
//! Run with: `cargo run -p gpui --example hide_window`

use gpui::{App, Bounds, Context, Window, WindowBounds, WindowOptions, div, prelude::*, px, rgb, size};
use gpui_platform::application;
use std::time::Duration;

struct Counter {
    shown: usize,
}

impl Render for Counter {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .bg(rgb(0x202020))
            .text_color(rgb(0xffffff))
            .child(format!("shown {} times — state survives hiding", self.shown))
    }
}

fn main() {
    application().run(|cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(420.), px(160.)), cx);
        let window = cx
            .open_window(WindowOptions { window_bounds: Some(WindowBounds::Windowed(bounds)), ..Default::default() }, |_, cx| {
                cx.new(|_| Counter { shown: 1 })
            })
            .unwrap();
        cx.activate(true);
        // Hide for a second, then show again, forever.
        cx.spawn(async move |cx| loop {
            cx.background_executor().timer(Duration::from_secs(1)).await;
            let _ = window.update(cx, |_, window, _| window.hide_window());
            cx.background_executor().timer(Duration::from_secs(1)).await;
            let _ = window.update(cx, |counter, window, cx| {
                counter.shown += 1;
                cx.notify();
                window.activate_window();
            });
        })
        .detach();
    });
}
