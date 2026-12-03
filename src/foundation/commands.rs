use crate::console::ConsoleInternals as _;
use std::io::Write as _;
use std::path::Path;

use comfy_table::Cell;

use super::{Application, ServiceProvider};
use crate::config::dotenv;
use crate::console::markup::clean;
use crate::console::theme::Tone;
use crate::console::{Console, Verbosity, clap};
use crate::container::Registrar;
use crate::crypt::Encrypter;
use crate::routing::RouteInfo;

pub(super) struct ConsoleServiceProvider;

impl ServiceProvider for ConsoleServiceProvider {
    fn register(&self, app: &mut Registrar) {
        app.instance(super::Inspiring::default());

        let commands = app.commands();
        commands.add::<Serve>();
        commands.add::<RouteList>();
        commands.add::<KeyGenerate>();
        commands.add::<List>();
        commands.add::<Help>();
        crate::schedule::commands::register(commands);
        crate::queue::commands::register(commands);
        crate::workflow::commands::register(commands);
        #[cfg(feature = "reverb")]
        laravel_reverb::reverb::register(commands);
        #[cfg(feature = "database")]
        crate::db::register_commands(commands);
        #[cfg(feature = "database")]
        crate::db::register_seed_command(commands);
    }
}

/// Serve the application.
#[derive(clap::Parser)]
#[command(name = "serve")]
struct Serve {
    /// The address to listen on, instead of the server configuration's.
    #[arg(long, value_name = "ADDRESS")]
    host: Option<String>,
    /// The port to listen on, instead of the server configuration's.
    #[arg(long, value_name = "PORT")]
    port: Option<u16>,
}

#[crate::console::command(long_running)]
impl Serve {
    async fn handle(self, app: &Application, console: &mut Console) -> crate::Result<u8> {
        if console.is_captured() {
            console.error("the `serve` command requires the application's binary; use HTTP requests to test the application in-process");
            return Ok(1);
        }

        let host = self.host.unwrap_or_else(|| app.config().server.host.clone());
        let port = self.port.unwrap_or_else(|| app.config().server.port);

        use crate::ErrorContext as _;

        app.clone()
            .serve_with_output((host.as_str(), port), console)
            .await
            .with_context(|| format!("failed to serve on `{host}:{port}`"))?;

        Ok(0)
    }
}

/// List registered routes.
#[derive(clap::Parser)]
#[command(name = "route:list")]
struct RouteList {
    /// Print the routes as JSON.
    #[arg(long)]
    json: bool,
    /// Only include handlers containing this text.
    #[arg(long, value_name = "TEXT")]
    handler: Option<String>,
    /// Only include URIs containing this text.
    #[arg(long, value_name = "TEXT")]
    path: Option<String>,
    /// Only include routes that answer this method.
    #[arg(long, value_name = "METHOD")]
    method: Option<String>,
    /// Show each route's middleware under its handler, as `-v` does.
    #[arg(long)]
    middleware: bool,
}

#[crate::console::command]
impl RouteList {
    async fn handle(self, app: &Application, console: &mut Console) -> crate::Result<()> {
        let routes: Vec<&RouteInfo> = app
            .routes()
            .iter()
            .filter(|route| {
                self.handler
                    .as_ref()
                    .is_none_or(|handler| route.handler.contains(handler.as_str()))
            })
            .filter(|route| self.path.as_ref().is_none_or(|path| route.uri.contains(path.as_str())))
            .filter(|route| {
                self.method.as_ref().is_none_or(|method| {
                    route.methods.iter().any(|candidate| {
                        candidate.eq_ignore_ascii_case("ANY") || candidate.eq_ignore_ascii_case(method)
                    })
                })
            })
            .collect();

        if self.json {
            console.line(serde_json::to_string(&routes)?);
            return Ok(());
        }

        if routes.is_empty() {
            console.info("No routes found.");
            return Ok(());
        }

        let (headers, rows) = route_rows(&routes, self.middleware || console.is_verbose(), console);
        console.listing(headers, rows);

        Ok(())
    }
}

/// Generate an application key.
#[derive(clap::Parser)]
#[command(name = "key:generate")]
struct KeyGenerate {
    /// Print the key without changing `.env`.
    #[arg(long)]
    show: bool,
    /// Replace an existing key, making previously encrypted data unreadable.
    #[arg(long)]
    force: bool,
}

#[crate::console::command]
impl KeyGenerate {
    async fn handle(self, console: &mut Console) -> crate::Result<u8> {
        let key = Encrypter::generate_key(crate::config().app.cipher);
        if self.show {
            console.line(key);
            return Ok(0);
        }

        use crate::ErrorContext as _;

        let path = Path::new(".env");
        let contents = read_env_file(path, Path::new(".env.example")).context("failed to read `.env`")?;
        let contents = match with_key(&contents, &key, self.force) {
            Ok(contents) => contents,
            Err(error) => {
                console.error(clean(&error));
                return Ok(1);
            }
        };

        write_env_file(path, &contents).context("failed to write `.env`")?;
        console.success("Application key set.");

        Ok(0)
    }
}

/// List the available commands.
#[derive(clap::Parser)]
#[command(name = "list")]
struct List;

#[crate::console::command]
impl List {
    async fn handle(self, console: &mut Console) -> crate::Result<()> {
        let mut definition = crate::console::commands();
        console.help(&definition.render_help());
        Ok(())
    }
}

/// Display help for a command.
#[derive(clap::Parser)]
#[command(name = "help")]
struct Help {
    /// The command to describe; omit it to list all commands.
    command: Option<String>,
}

#[crate::console::command]
impl Help {
    async fn handle(self, console: &mut Console) -> crate::Result<u8> {
        let mut definition = crate::console::commands();
        let Some(name) = self.command else {
            console.help(&definition.render_help());
            return Ok(0);
        };

        if let Some(command) = definition.find_subcommand_mut(&name) {
            console.help(&command.render_long_help());
            Ok(0)
        } else {
            let error = clap::Error::raw(
                clap::error::ErrorKind::InvalidSubcommand,
                format!("unknown command `{name}`"),
            )
            .format(&mut definition);
            console.argument_error(&error);
            Ok(2)
        }
    }
}

/// The `.env` file's contents, or the example file's when there's no `.env`
/// yet, so a fresh checkout starts from the example's settings.
///
/// Only missing files fall back. Other read failures must not discard the
/// real file's secrets or the example's settings.
fn read_env_file(path: &Path, example: &Path) -> std::io::Result<String> {
    match std::fs::read_to_string(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => match std::fs::read_to_string(example) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
            result => result,
        },
        result => result,
    }
}

/// Write the file beside `.env` and move it into place, so a full disk or a crash never leaves
/// half a file. The new file keeps the old one's permissions, or is readable by its owner only
/// when there's no old one.
fn write_env_file(path: &Path, contents: &str) -> std::io::Result<()> {
    // Writing through a symlink keeps a shared `.env` shared...
    let path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_owned());
    let temporary = path.with_file_name(format!(".env.{}.tmp", std::process::id()));
    let original = std::fs::metadata(&path).ok().map(|metadata| metadata.permissions());

    let mut options = std::fs::OpenOptions::new();
    // A new file, so a symlink or file already at the temporary path is never written through...
    options.write(true).create_new(true);
    // Owner-only from the start, so the key is never readable by others while it's written...
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);

    let mut file = match options.open(&temporary) {
        // Left by a crashed run, or planted: removing it unlinks a symlink without following it...
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            std::fs::remove_file(&temporary)?;
            options.open(&temporary)?
        }
        file => file?,
    };
    let written = (|| {
        if let Some(original) = original {
            file.set_permissions(original)?;
        }
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temporary, &path)
    })();

    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }

    match written {
        // A bind-mounted `.env`, as in a container, can't be replaced, only written in place...
        Err(error) if error.kind() == std::io::ErrorKind::ResourceBusy => std::fs::write(&path, contents),
        written => written,
    }
}

fn with_key(contents: &str, key: &str, force: bool) -> Result<String, String> {
    let vars = dotenv::parse(contents).map_err(|error| format!("failed to read `.env`: {error}"))?;

    if dotenv::value(&vars, "APP_KEY").is_some_and(|current| !current.is_empty()) && !force {
        return Err(
            "an application key is already set; pass `--force` to replace it, which signs out every visitor and makes existing encrypted data unreadable unless the old key is in `APP_PREVIOUS_KEYS`"
                .to_owned(),
        );
    }

    let line = format!("APP_KEY={key}");
    let contents = contents.strip_prefix('\u{feff}').unwrap_or(contents);
    let contents = if contents.lines().any(|existing| dotenv::assigns(existing, "APP_KEY")) {
        contents
            .split_inclusive('\n')
            .map(|existing| {
                let text = existing.trim_end_matches(['\r', '\n']);
                if dotenv::assigns(text, "APP_KEY") {
                    format!("{line}{}", &existing[text.len()..])
                } else {
                    existing.to_owned()
                }
            })
            .collect()
    } else {
        let newline = if contents.contains("\r\n") { "\r\n" } else { "\n" };
        format!("{line}{newline}{contents}")
    };

    match dotenv::parse(&contents) {
        Ok(vars) if dotenv::value(&vars, "APP_KEY") == Some(key) => Ok(contents),
        _ => Err("failed to set the key: write `APP_KEY=` on a line of its own in `.env`, and try again".to_owned()),
    }
}

fn route_rows(routes: &[&RouteInfo], with_middleware: bool, console: &Console) -> (Vec<&'static str>, Vec<Vec<Cell>>) {
    let domains = routes.iter().any(|route| route.domain.is_some());
    let full_paths = console.verbosity() >= Verbosity::VeryVerbose;
    let handlers: Vec<_> = routes.iter().map(|route| route.handler.as_str()).collect();
    let accent = Tone::Accent.table(console.stdout_colors());
    let mut headers = vec!["Method"];
    if domains {
        headers.push("Domain");
    }
    headers.extend(["URI", "Handler"]);

    let rows = routes
        .iter()
        .map(|route| {
            let mut handler = if full_paths {
                route.handler.clone()
            } else {
                handler_label(&route.handler, &handlers)
            };
            if with_middleware {
                for middleware in &route.middleware {
                    handler.push_str("\n⇂ ");
                    handler.push_str(if full_paths {
                        middleware
                    } else {
                        middleware
                            .split('<')
                            .next()
                            .unwrap_or(middleware)
                            .rsplit("::")
                            .next()
                            .unwrap_or(middleware)
                    });
                }
            }
            let mut row = vec![Cell::new(route.methods.join("|")).fg(accent)];
            if domains {
                row.push(Cell::new(route.domain.as_deref().unwrap_or_default()));
            }
            row.extend([Cell::new(&route.uri), Cell::new(handler)]);
            row
        })
        .collect();

    (headers, rows)
}

fn handler_label(handler: &str, handlers: &[&str]) -> String {
    if handler.contains("{{closure}}") {
        return "Closure".to_owned();
    }

    for depth in 2..=handler.split("::").count() {
        let label = handler_suffix(handler, depth);
        if !handlers
            .iter()
            .any(|other| *other != handler && handler_suffix(other, depth) == label)
        {
            return label;
        }
    }

    handler.to_owned()
}

fn handler_suffix(handler: &str, depth: usize) -> String {
    let parts: Vec<_> = handler.split("::").collect();
    let start = parts.len().saturating_sub(depth);
    if start == 0 {
        return handler.to_owned();
    }
    let suffix = parts[start..].join("::");
    if parts[0] == "app" {
        suffix
    } else {
        format!("{}::{suffix}", parts[0])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn directory(name: &str) -> std::path::PathBuf {
        let directory = std::env::temp_dir().join(format!("laravel-console-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        directory
    }

    #[test]
    fn line_endings_are_kept() {
        assert_eq!(
            with_key("APP_NAME=Laravel\r\nAPP_KEY=\r\nAPP_ENV=local", "base64:new", false).unwrap(),
            "APP_NAME=Laravel\r\nAPP_KEY=base64:new\r\nAPP_ENV=local"
        );
        assert_eq!(
            with_key("APP_NAME=Laravel\r\n", "base64:new", false).unwrap(),
            "APP_KEY=base64:new\r\nAPP_NAME=Laravel\r\n"
        );
    }

    #[test]
    fn env_files_are_replaced_whole() {
        let directory = directory("replaced");
        let path = directory.join(".env");
        std::fs::write(&path, "APP_KEY=\n").unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();

        write_env_file(&path, "APP_KEY=base64:new\n").unwrap();

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "APP_KEY=base64:new\n");
        let files: Vec<_> = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(files, [".env"]);
        #[cfg(unix)]
        assert_eq!(
            std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&path).unwrap().permissions()) & 0o777,
            0o600
        );
        let _ = std::fs::remove_dir_all(directory);
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_env_files_are_written_through() {
        let directory = directory("symlinked");
        let shared = directory.join("shared.env");
        let path = directory.join(".env");
        std::fs::write(&shared, "APP_KEY=\n").unwrap();
        std::os::unix::fs::symlink(&shared, &path).unwrap();

        write_env_file(&path, "APP_KEY=base64:new\n").unwrap();

        assert!(std::fs::symlink_metadata(&path).unwrap().is_symlink());
        assert_eq!(std::fs::read_to_string(&shared).unwrap(), "APP_KEY=base64:new\n");
        let _ = std::fs::remove_dir_all(directory);
    }

    #[cfg(unix)]
    #[test]
    fn env_files_never_write_through_a_symlink_at_the_temporary_path() {
        let directory = directory("planted");
        let path = directory.join(".env");
        let target = directory.join("elsewhere");
        std::fs::write(&path, "APP_KEY=\n").unwrap();
        std::fs::write(&target, "untouched").unwrap();
        std::os::unix::fs::symlink(&target, directory.join(format!(".env.{}.tmp", std::process::id()))).unwrap();

        write_env_file(&path, "APP_KEY=base64:new\n").unwrap();

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "APP_KEY=base64:new\n");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "untouched");
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn keys_are_set_where_theyre_assigned() {
        let contents = with_key("APP_NAME=Laravel\nAPP_KEY=\nAPP_ENV=local\n", "base64:new", false).unwrap();

        assert_eq!(contents, "APP_NAME=Laravel\nAPP_KEY=base64:new\nAPP_ENV=local\n");
    }

    #[test]
    fn keys_are_added_when_missing() {
        assert_eq!(
            with_key("APP_NAME=Laravel\n", "base64:new", false).unwrap(),
            "APP_KEY=base64:new\nAPP_NAME=Laravel\n"
        );
    }

    #[rstest::rstest]
    #[case::plain("APP_KEY=base64:old\n")]
    #[case::exported("export APP_KEY=base64:old\n")]
    #[case::spaced("  APP_KEY = base64:old\n")]
    #[case::quoted("APP_KEY=\"base64:old\"\n")]
    #[case::after_a_byte_order_mark("\u{feff}APP_KEY=base64:old\n")]
    #[case::after_an_empty_one("APP_KEY=base64:old\nAPP_KEY=\n")]
    fn existing_keys_are_only_replaced_by_force(#[case] contents: &str) {
        assert!(with_key(contents, "base64:new", false).is_err());

        let replaced = with_key(contents, "base64:new", true).unwrap();
        let vars = dotenv::parse(&replaced).unwrap();
        assert_eq!(dotenv::value(&vars, "APP_KEY"), Some("base64:new"));
        assert!(!replaced.contains("old"), "{replaced}");
    }

    #[test]
    fn invalid_env_files_are_left_alone() {
        assert!(with_key("APP NAME=Laravel\n", "base64:new", true).is_err());
    }

    #[test]
    fn a_missing_env_file_starts_from_the_example() {
        let directory = directory("missing");
        std::fs::write(directory.join(".env.example"), "APP_NAME=Laravel\n").unwrap();

        let contents = read_env_file(&directory.join(".env"), &directory.join(".env.example")).unwrap();

        assert_eq!(contents, "APP_NAME=Laravel\n");
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn env_and_example_files_that_cant_be_read_are_errors() {
        for (name, env, example) in [
            (
                "unreadable",
                Some(&b"DB_PASSWORD=secret\n# caf\xe9\n"[..]),
                &b"APP_KEY=\n"[..],
            ),
            ("unreadable-example", None, &b"APP_KEY=\n# caf\xe9\n"[..]),
        ] {
            let directory = directory(name);
            if let Some(env) = env {
                std::fs::write(directory.join(".env"), env).unwrap();
            }
            std::fs::write(directory.join(".env.example"), example).unwrap();

            let result = read_env_file(&directory.join(".env"), &directory.join(".env.example"));

            assert!(result.is_err(), "{name}");
            let _ = std::fs::remove_dir_all(directory);
        }
    }

    #[test]
    fn missing_env_and_example_files_start_empty() {
        let directory = directory("missing-both");

        let contents = read_env_file(&directory.join(".env"), &directory.join(".env.example")).unwrap();

        assert_eq!(contents, "");
        let _ = std::fs::remove_dir_all(directory);
    }
}
