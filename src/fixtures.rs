//! Test data loaded from JSON and BSON files, one per collection.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bson::{Bson, Document, doc};
use tracing::info;

use crate::error::{Error, Result};
use crate::scram;
use crate::trace::TARGET;
use crate::wire::{CommandError, Connection};

/// Limit for authenticating and for each insert.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);
/// Documents and bytes per `insert`; mongod accepts 100 000 and 48 MB.
const BATCH_DOCUMENTS: usize = 1000;
const BATCH_BYTES: usize = 16 * 1024 * 1024;
/// The largest document mongod stores.
const MAX_DOCUMENT_BYTES: usize = 16 * 1024 * 1024;

/// The documents of one fixture file.
#[derive(Debug)]
pub(crate) struct Fixture {
    database: String,
    collection: String,
    file: PathBuf,
    documents: Vec<Document>,
    /// The encoded size of each document.
    sizes: Vec<usize>,
}

fn error(path: &Path, message: impl std::fmt::Display) -> Error {
    Error::Fixture(format!("{}: {message}", path.display()))
}

/// The entries of `dir`, sorted so that loading is deterministic.
fn entries(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = fs::read_dir(dir)
        .and_then(|entries| {
            entries
                .map(|e| e.map(|e| e.path()))
                .collect::<std::io::Result<Vec<_>>>()
        })
        .map_err(|e| error(dir, e))?;
    paths.sort();
    Ok(paths)
}

/// The collection `path` holds, if it is a fixture file: `<name>.json` or
/// `<name>.bson`, other than what `mongodump` writes besides the documents.
fn collection_name(path: &Path) -> Option<&str> {
    let (name, extension) = path.file_name()?.to_str()?.rsplit_once('.')?;
    let documents = match extension {
        "json" => !name.ends_with(".metadata"),
        "bson" => true,
        _ => false,
    };
    let fixture = documents
        && !name.is_empty()
        && !name.starts_with("system.")
        // Reading e.g. a named pipe could block forever.
        && path.is_file();
    fixture.then_some(name)
}

/// Reads the fixtures of one database from `dir/<collection>.{json,bson}`.
pub(crate) fn read_database(database: &str, dir: &Path) -> Result<Vec<Fixture>> {
    let fixtures = read_collections(database, dir)?;
    if fixtures.is_empty() {
        return Err(error(dir, "no .json or .bson fixture files found"));
    }
    Ok(fixtures)
}

/// Reads `dir/<database>/<collection>.{json,bson}`.
pub(crate) fn read_databases(dir: &Path) -> Result<Vec<Fixture>> {
    let mut fixtures = Vec::new();
    for path in entries(dir)? {
        if path.is_dir() {
            let database = path
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| error(&path, "the database name is not valid UTF-8"))?;
            fixtures.extend(read_collections(database, &path)?);
        } else if collection_name(&path).is_some()
            // `mongodump --oplog` writes this at the root; it is not replayed.
            && path.file_name() != Some("oplog.bson".as_ref())
        {
            return Err(error(
                &path,
                "fixture files go in a directory named after their database",
            ));
        }
    }
    if fixtures.is_empty() {
        return Err(error(dir, "no <database>/<collection>.json or .bson files"));
    }
    Ok(fixtures)
}

fn read_collections(database: &str, dir: &Path) -> Result<Vec<Fixture>> {
    let mut fixtures = Vec::new();
    for file in entries(dir)? {
        let Some(collection) = collection_name(&file) else {
            continue;
        };
        let is_bson = file.extension().is_some_and(|e| e == "bson");
        let collection = match is_bson {
            true => dumped_collection_name(&file)?,
            false => None,
        }
        .unwrap_or_else(|| collection.to_string());
        // The metadata may name one even if the file name does not.
        if collection.starts_with("system.") {
            continue;
        }
        let bytes = fs::read(&file).map_err(|e| error(&file, e))?;
        let documents = if is_bson {
            parse_bson(&bytes)
        } else {
            parse_json(&bytes)
        }
        .map_err(|message| error(&file, message))?;
        // Found now rather than after inserting part of the data.
        let mut sizes = Vec::with_capacity(documents.len());
        for (i, document) in documents.iter().enumerate() {
            let at = |message| error(&file, format!("document #{}: {message}", i + 1));
            // E.g. a NUL in a field name.
            let size = bson::to_vec(document).map_err(|e| at(e.to_string()))?.len();
            if size > MAX_DOCUMENT_BYTES {
                return Err(at(format!("{size} bytes, over MongoDB's 16 MiB limit")));
            }
            sizes.push(size);
        }
        fixtures.push(Fixture {
            database: database.to_string(),
            collection,
            documents,
            sizes,
            file,
        });
    }
    Ok(fixtures)
}

/// The collection `mongodump` took `file` from, according to the metadata next
/// to it: it escapes or truncates some names to make file names.
fn dumped_collection_name(file: &Path) -> Result<Option<String>> {
    let metadata = file.with_extension("metadata.json");
    if !metadata.is_file() {
        return Ok(None);
    }
    let bytes = fs::read(&metadata).map_err(|e| error(&metadata, e))?;
    let value: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|e| error(&metadata, e))?;
    // Older versions of mongodump do not record it.
    Ok(value["collectionName"].as_str().map(str::to_string))
}

/// Extended JSON: an array of documents, or documents one after another (as
/// `mongoexport` writes them).
fn parse_json(bytes: &[u8]) -> std::result::Result<Vec<Document>, String> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let values: serde_json::Result<Vec<serde_json::Value>> =
        if bytes.trim_ascii_start().starts_with(b"[") {
            serde_json::from_slice(bytes)
        } else {
            serde_json::Deserializer::from_slice(bytes)
                .into_iter()
                .collect()
        };
    // serde_json's errors end with the line and column.
    values
        .map_err(|e| e.to_string())?
        .into_iter()
        .enumerate()
        .map(|(i, value)| match Bson::try_from(value) {
            Ok(Bson::Document(document)) => Ok(document),
            Ok(_) => Err(format!("document #{}: not an object", i + 1)),
            Err(e) => Err(format!("document #{}: {e}", i + 1)),
        })
        .collect()
}

/// Concatenated BSON documents, as in `mongodump`'s `.bson` files.
fn parse_bson(mut bytes: &[u8]) -> std::result::Result<Vec<Document>, String> {
    let mut documents = Vec::new();
    while !bytes.is_empty() {
        let document = Document::from_reader(&mut bytes)
            .map_err(|e| format!("document #{}: {e}", documents.len() + 1))?;
        documents.push(document);
    }
    Ok(documents)
}

/// Inserts `fixtures` into the mongod on `port`, authenticating first with
/// `credentials`, if any.
pub(crate) fn load(
    port: u16,
    credentials: Option<(&str, &str)>,
    fixtures: &[Fixture],
) -> Result<()> {
    let deadline = || Instant::now() + COMMAND_TIMEOUT;
    let failed = |e: CommandError| Error::Fixture(format!("connecting to mongod: {e}"));
    let mut connection = Connection::open(port, deadline()).map_err(failed)?;
    if let Some((user, password)) = credentials {
        scram::authenticate(&mut connection, user, password)
            .map_err(|e| Error::Fixture(format!("authenticating: {e}")))?;
    }
    for fixture in fixtures {
        insert(&mut connection, fixture, deadline)?;
        info!(
            target: TARGET,
            "Loaded {} documents into {}.{}",
            fixture.documents.len(),
            fixture.database,
            fixture.collection
        );
    }
    Ok(())
}

fn insert(
    connection: &mut Connection,
    fixture: &Fixture,
    deadline: impl Fn() -> Instant,
) -> Result<()> {
    let Fixture {
        database,
        collection,
        file,
        documents,
        sizes,
    } = fixture;
    let mut run = |command| {
        connection.set_deadline(deadline());
        connection
            .run(database, command)
            .map_err(|e| error(file, e))
    };
    if documents.is_empty() {
        // The collection is still expected to exist.
        const NAMESPACE_EXISTS: &str = "(code 48)";
        return match run(doc! { "create": collection }) {
            Ok(reply) => check_write_concern(file, &reply),
            Err(e) if e.to_string().ends_with(NAMESPACE_EXISTS) => Ok(()),
            Err(e) => Err(e),
        };
    }
    let mut start = 0;
    while start < documents.len() {
        let batch = &documents[start..start + batch_len(&sizes[start..])];
        let reply = run(doc! { "insert": collection, "documents": batch.to_vec() })?;
        if let Ok(errors) = reply.get_array("writeErrors")
            && let Some(first) = errors.first().and_then(Bson::as_document)
        {
            let index = first.get_i32("index").unwrap_or(0).unsigned_abs() as usize;
            return Err(error(
                file,
                format!(
                    "document #{}: {}",
                    start + index + 1,
                    first.get_str("errmsg").unwrap_or("insert failed")
                ),
            ));
        }
        check_write_concern(file, &reply)?;
        start += batch.len();
    }
    Ok(())
}

/// mongod replies `ok` even if a write was not acknowledged as requested.
fn check_write_concern(file: &Path, reply: &Document) -> Result<()> {
    match reply.get_document("writeConcernError") {
        Ok(e) => Err(error(
            file,
            format!(
                "write concern error: {}",
                e.get_str("errmsg").unwrap_or("write not acknowledged")
            ),
        )),
        Err(_) => Ok(()),
    }
}

/// How many of the documents with these `sizes` go into the next `insert`: at
/// least one.
fn batch_len(sizes: &[usize]) -> usize {
    let mut bytes = 0;
    let fitting = sizes
        .iter()
        .take(BATCH_DOCUMENTS)
        .take_while(|&&size| {
            bytes += size;
            bytes <= BATCH_BYTES
        })
        .count();
    fitting.max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::tests::fake_server;

    fn write(dir: &Path, name: &str, contents: &[u8]) {
        let path = dir.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }

    #[test]
    fn reads_a_directory_of_databases() {
        let dir = tempfile::tempdir().unwrap();
        let oid = "507f1f77bcf86cd799439011";
        write(
            dir.path(),
            "shop/array.json",
            format!(r#"[{{"z": 1, "a": {{"$oid": "{oid}"}}}}, {{"n": {{"$numberLong": "5"}}}}]"#)
                .as_bytes(),
        );
        write(
            dir.path(),
            "shop/lines.json",
            b"\xef\xbb\xbf{\"n\": 1}\n{\"n\": 2}\n",
        );
        write(dir.path(), "shop/empty.json", b"[]");
        let dump = [doc! { "n": 1 }, doc! { "n": 2 }]
            .map(|d| bson::to_vec(&d).unwrap())
            .concat();
        write(dir.path(), "users/dumped.bson", &dump);
        write(
            dir.path(),
            "users/dumped.metadata.json",
            br#"{"collectionName": "dumped"}"#,
        );
        write(dir.path(), "users/system.views.bson", b"not loaded");
        write(dir.path(), "users/README.md", b"not loaded");
        write(dir.path(), "users/folder.json/nested", b"not loaded");
        write(dir.path(), "users/v2.metadata.bson", &dump);

        let fixtures = read_databases(dir.path()).unwrap();
        let summary: Vec<_> = fixtures
            .iter()
            .map(|f| {
                (
                    f.database.as_str(),
                    f.collection.as_str(),
                    f.documents.len(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                ("shop", "array", 2),
                ("shop", "empty", 0),
                ("shop", "lines", 2),
                ("users", "dumped", 2),
                ("users", "v2.metadata", 2)
            ]
        );
        // Extended JSON is decoded, and the field order is kept.
        let first = &fixtures[0].documents[0];
        assert_eq!(first.keys().collect::<Vec<_>>(), ["z", "a"]);
        assert_eq!(first.get_object_id("a").unwrap().to_hex(), oid);
        assert_eq!(fixtures[0].documents[1].get_i64("n"), Ok(5));
    }

    #[test]
    fn malformed_files_are_reported_with_their_position() {
        for (name, contents, position) in [
            ("a.json", &b"{\"n\": 1}\n{\"n\": }\n"[..], "line 2"),
            ("a.json", b"[{\"n\": 1},\n oops]", "line 2"),
            ("a.json", b"[{}, 3]", "document #2"),
            ("a.json", b"[{}, {\"a\\u0000b\": 1}]", "document #2"),
            (
                "a.json",
                b"[{}, {\"a\": {\"$oid\": \"no\"}}]",
                "document #2",
            ),
            ("a.bson", b"\x05\0\0\0\0garbage", "document #2"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            write(dir.path(), name, contents);
            let err = read_database("db", dir.path()).unwrap_err().to_string();
            assert!(err.contains(name) && err.contains(position), "{err}");
        }
    }

    #[test]
    fn a_wrong_directory_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        for result in [
            read_database("db", &dir.path().join("missing")),
            read_database("db", dir.path()),
            read_databases(dir.path()),
        ] {
            assert!(matches!(result, Err(Error::Fixture(_))), "{result:?}");
        }
        write(dir.path(), "coll.json", b"[]");
        let err = read_databases(dir.path()).unwrap_err().to_string();
        assert!(err.contains("named after their database"), "{err}");
    }

    #[test]
    fn reads_what_mongodump_writes() {
        let dir = tempfile::tempdir().unwrap();
        let dump = bson::to_vec(&doc! { "n": 1 }).unwrap();
        write(dir.path(), "oplog.bson", &dump);
        write(dir.path(), "db/a%2Fb.bson", &dump);
        write(
            dir.path(),
            "db/a%2Fb.metadata.json",
            br#"{"indexes": [], "collectionName": "a/b"}"#,
        );
        write(dir.path(), "db/old.bson", &dump);
        write(dir.path(), "db/old.metadata.json", br#"{"indexes": []}"#);
        write(dir.path(), "db/system%2Eviews.bson", b"not read");
        write(
            dir.path(),
            "db/system%2Eviews.metadata.json",
            br#"{"collectionName": "system.views"}"#,
        );
        let names: Vec<String> = read_databases(dir.path())
            .unwrap()
            .into_iter()
            .map(|f| f.collection)
            .collect();
        assert_eq!(names, ["a/b", "old"]);
    }

    #[test]
    fn oversized_documents_are_rejected_before_inserting() {
        let dir = tempfile::tempdir().unwrap();
        let big = format!("{{}}\n{{\"a\": \"{}\"}}", "x".repeat(MAX_DOCUMENT_BYTES));
        write(dir.path(), "a.json", big.as_bytes());
        let err = read_database("db", dir.path()).unwrap_err().to_string();
        assert!(
            err.contains("a.json: document #2") && err.contains("16 MiB"),
            "{err}"
        );
    }

    #[test]
    fn a_write_concern_error_is_a_failure() {
        for contents in ["[]", "[{}]"] {
            let dir = tempfile::tempdir().unwrap();
            write(dir.path(), "a.json", contents.as_bytes());
            let fixtures = read_database("db", dir.path()).unwrap();
            let (port, _) = fake_server(|_| {
                Some(doc! { "ok": 1.0, "writeConcernError": { "errmsg": "no majority" } })
            });
            let err = load(port, None, &fixtures).unwrap_err().to_string();
            assert!(
                err.contains("a.json") && err.contains("no majority"),
                "{err}"
            );
        }
    }

    #[test]
    fn inserts_in_batches_and_reports_the_rejected_document() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "empty.json", b"");
        write(dir.path(), "many.json", "{}\n".repeat(1500).as_bytes());
        let fixtures = read_database("db", dir.path()).unwrap();
        let (port, received) = fake_server(|c| {
            let second_batch = c.get_array("documents").is_ok_and(|d| d.len() == 500);
            Some(if second_batch {
                doc! { "ok": 1.0, "writeErrors": [{ "index": 2, "errmsg": "duplicate key" }] }
            } else {
                doc! { "ok": 1.0 }
            })
        });
        let err = load(port, None, &fixtures).unwrap_err().to_string();
        assert!(
            err.contains("many.json: document #1003: duplicate key"),
            "{err}"
        );
        let received = received.lock().unwrap();
        assert_eq!(received[0], doc! { "create": "empty", "$db": "db" });
        assert_eq!(received[1].get_array("documents").unwrap().len(), 1000);
    }
}
