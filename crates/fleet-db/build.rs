// `sqlx::migrate!` embeds the SQL files at compile time. Without this line,
// Cargo wouldn't know to rebuild when a migration file is added or changed.
fn main() {
    println!("cargo:rerun-if-changed=../../migrations");
}
