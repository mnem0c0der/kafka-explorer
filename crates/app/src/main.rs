// Task 13 removes this allow once the window uses the helpers.
#![allow(dead_code)]

mod format;
mod strings;
mod virtual_list;

fn main() {
    println!("kafka-explorer {}", env!("CARGO_PKG_VERSION"));
}
