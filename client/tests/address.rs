//! A profile's token goes to the profile's own address and to no other.

mod common;

use std::time::Duration;

use common::*;
use siglake_client::config::{Connection, Environment, Profile, Profiles};

fn asked_at(endpoint: &str, config: &std::path::Path) -> (Option<String>, Option<String>, bool) {
    let connection = Connection { endpoint: Some(endpoint.to_string()), profile: None, token_file: None, token_stdin: false, ca_file: None, connect_timeout: Duration::from_secs(10) };
    let resolved = connection.resolve(&Environment { token: None, config: config.to_path_buf() }, None).unwrap();
    assert_eq!(resolved.endpoint, endpoint.trim());
    (resolved.token, resolved.token_withheld, resolved.ca_file.is_some())
}

#[test]
fn a_profiles_token_is_given_to_its_own_address_however_that_is_written_and_to_no_other() {
    let dir = scratch_dir("address");
    let config = dir.join("config.toml");
    let mut profiles = Profiles { current: Some("teama".into()), ..Profiles::default() };
    profiles.profiles.insert("teama".into(), Profile { endpoint: "https://gw.example.com/teama".into(), token: Some("token-of-team-a".into()), ca_file: Some("/etc/teama.pem".into()), ..Profile::default() });
    profiles.write(&config).unwrap();

    // The same reader, written another way.
    for same in ["https://gw.example.com/teama", "https://gw.example.com/teama/", "HTTPS://GW.Example.COM/teama", "https://gw.example.com:443/teama", " https://gw.example.com:443/teama// "] {
        assert_eq!(asked_at(same, &config), (Some("token-of-team-a".into()), None, true), "{same}");
    }
    // Another reader, or what may be one: the token stays where it is, and the command says whose it kept.
    for other in [
        "https://gw.example.com/TeamA",
        "https://gw.example.com/Teama/",
        "https://gw.example.com/teamb",
        "https://gw.example.com/teama/more",
        "https://gw.example.com/team",
        "https://gw.example.com",
        "http://gw.example.com/teama",
        "http://gw.example.com:443/teama",
        "https://gw.example.com:8443/teama",
        "https://gw.example.com.evil.example/teama",
        "https://evil.example/gw.example.com/teama",
        "https://gw.example.com./teama",
        "gw.example.com/teama",
    ] {
        assert_eq!(asked_at(other, &config), (None, Some("teama".into()), false), "{other}");
    }

    // A port that is the scheme's own is the same said or not, for http as for https.
    profiles.profiles.insert("teama".into(), Profile { endpoint: "http://Reader.Internal:80/".into(), token: Some("token-of-team-a".into()), ..Profile::default() });
    profiles.write(&config).unwrap();
    assert_eq!(asked_at("http://reader.internal", &config).0.as_deref(), Some("token-of-team-a"));
    assert_eq!(asked_at("http://reader.internal:8080", &config), (None, Some("teama".into()), false));
    assert_eq!(asked_at("https://reader.internal:80", &config), (None, Some("teama".into()), false));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_program_sends_no_token_to_a_path_in_another_case() {
    let dir = scratch_dir("address-sent");
    let config = dir.join("config.toml");
    let fake = Fake::apart(vec![reply(whole("200 OK", "text/csv", "", "n\n1\n")), reply(whole("200 OK", "text/csv", "", "n\n1\n"))]);
    let mut profiles = Profiles { current: Some("teama".into()), ..Profiles::default() };
    profiles.profiles.insert("teama".into(), Profile { endpoint: format!("{}/teama", fake.url()), token: Some("token-of-team-a".into()), ..Profile::default() });
    profiles.write(&config).unwrap();

    let mut own = siglake(&["sql", "select 1", "--format", "csv"]);
    own.env("SIGLAKE_CONFIG", &config);
    let own = ran(own, Duration::from_secs(20));
    assert_eq!(own.code, Some(0), "{own:?}");
    let mut other = siglake(&["sql", "select 1", "--format", "csv", "--endpoint", &format!("{}/TeamA", fake.url())]);
    other.env("SIGLAKE_CONFIG", &config);
    let other = ran(other, Duration::from_secs(20));
    assert_eq!(other.code, Some(0), "{other:?}");

    let requests = fake.requests();
    assert!(requests[0].starts_with("POST /teama/api/v1/sql ") && requests[0].to_lowercase().contains("authorization: bearer token-of-team-a"), "{}", requests[0].lines().next().unwrap());
    assert!(requests[1].starts_with("POST /TeamA/api/v1/sql "), "{}", requests[1].lines().next().unwrap());
    assert!(!requests[1].to_lowercase().contains("authorization") && !requests[1].contains("token-of-team-a"), "the token went to an address that is not the profile's");
    std::fs::remove_dir_all(dir).unwrap();
}
