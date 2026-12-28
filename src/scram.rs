//! SCRAM-SHA-256 authentication (RFC 7677), needed to load fixtures into a
//! mongod running with `--auth`.

use std::io;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bson::spec::BinarySubtype;
use bson::{Binary, Document, doc};
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

use crate::wire::{CommandError, Connection, invalid};

/// Authenticates `user`, defined in the `admin` database, on `connection`.
pub(crate) fn authenticate(
    connection: &mut Connection,
    user: &str,
    password: &str,
) -> Result<(), CommandError> {
    let nonce = STANDARD.encode(rand::random::<[u8; 24]>());
    let client = Client::new(user, password, &nonce)?;
    let first = connection.run(
        "admin",
        doc! {
            "saslStart": 1,
            "mechanism": "SCRAM-SHA-256",
            "payload": binary(client.first_message()),
            "options": { "skipEmptyExchange": true },
        },
    )?;
    let (last, server_signature) = client.final_message(payload(&first)?)?;
    let conversation = first
        .get("conversationId")
        .cloned()
        .ok_or_else(|| invalid("no conversationId in mongod's reply"))?;
    let step = |message: String| {
        doc! {
            "saslContinue": 1,
            "conversationId": conversation.clone(),
            "payload": binary(message),
        }
    };
    let reply = connection.run("admin", step(last))?;
    if payload(&reply)? != format!("v={server_signature}") {
        return Err(invalid("mongod failed to prove it knows the password").into());
    }
    if !reply.get_bool("done").unwrap_or(false) {
        connection.run("admin", step(String::new()))?;
    }
    Ok(())
}

fn binary(message: String) -> Binary {
    Binary {
        subtype: BinarySubtype::Generic,
        bytes: message.into_bytes(),
    }
}

fn payload(reply: &Document) -> io::Result<&str> {
    let bytes = reply.get_binary_generic("payload").map_err(invalid)?;
    std::str::from_utf8(bytes).map_err(invalid)
}

/// The client's side of the exchange, apart from the transport.
struct Client {
    password: String,
    first_bare: String,
    nonce: String,
}

impl Client {
    fn new(user: &str, password: &str, nonce: &str) -> io::Result<Self> {
        let user = user.replace('=', "=3D").replace(',', "=2C");
        Ok(Client {
            // mongod normalizes passwords the same way.
            password: stringprep::saslprep(password)
                .map_err(invalid)?
                .into_owned(),
            first_bare: format!("n={user},r={nonce}"),
            nonce: nonce.to_string(),
        })
    }

    fn first_message(&self) -> String {
        format!("n,,{}", self.first_bare)
    }

    /// The final message answering `server_first`, and the signature the
    /// server has to reply with.
    fn final_message(&self, server_first: &str) -> io::Result<(String, String)> {
        let field = |name: &str| {
            server_first
                .split(',')
                .find_map(|part| part.strip_prefix(name))
                .ok_or_else(|| invalid("malformed SCRAM message from mongod"))
        };
        let nonce = field("r=")?;
        if !nonce.starts_with(&self.nonce) {
            return Err(invalid("mongod changed the SCRAM nonce"));
        }
        let salt = STANDARD.decode(field("s=")?).map_err(invalid)?;
        let iterations: u32 = field("i=")?.parse().map_err(invalid)?;

        let mut salted = [0; 32];
        pbkdf2::pbkdf2_hmac::<Sha256>(self.password.as_bytes(), &salt, iterations, &mut salted);
        let client_key = hmac(&salted, b"Client Key");
        let stored_key = Sha256::digest(client_key);
        let without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!("{},{server_first},{without_proof}", self.first_bare);
        let signature = hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(signature)
            .map(|(k, s)| k ^ s)
            .collect();
        let server_signature = hmac(&hmac(&salted, b"Server Key"), auth_message.as_bytes());
        Ok((
            format!("{without_proof},p={}", STANDARD.encode(proof)),
            STANDARD.encode(server_signature),
        ))
    }
}

fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example exchange of RFC 7677.
    #[test]
    fn matches_the_rfc_example() {
        let client = Client::new("user", "pencil", "rOprNGfwEbeRWgbNEkqO").unwrap();
        assert_eq!(client.first_message(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let (last, server_signature) = client
            .final_message(
                "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
                 s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
            )
            .unwrap();
        assert_eq!(
            last,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
             p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        assert_eq!(
            server_signature,
            "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
        );
    }
}
