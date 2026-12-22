//! REQ-AMB-OBS-VERSION-ENDPOINT 的系统测试：以子进程启动已构建的 `amberlog`，请求 `GET /api/version`，与同一二进制的
//! `amberlog --version` 输出比对。

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::SystemTime;

use common::{BEARER, Fixture, amberlog};

/// `amberlog --version` 的输出（去掉行尾换行）。
fn version_line(f: &Fixture) -> String {
    let out = amberlog(f.root())
        .arg("--version")
        .output()
        .expect("运行 amberlog --version");
    assert!(out.status.success(), "amberlog --version 失败");
    String::from_utf8(out.stdout)
        .expect("--version 输出不是 UTF-8")
        .trim_end_matches('\n')
        .to_owned()
}

#[test]
fn obs_version_endpoint_matches_cli() {
    let f = Fixture::new();
    let s = f.start(&[]);
    let r = s.request("GET", "/api/version", &[("Authorization", BEARER)], b"");
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.header("content-type"), Some("application/json"));
    let body = r.json();
    let obj = body.as_object().expect("响应体应是 JSON 对象");
    let keys: Vec<_> = obj.keys().map(String::as_str).collect();
    assert_eq!(keys.len(), 2, "响应体应恰含两个键：{body}");
    let version = obj["version"].as_str().expect("version 应是字符串");
    let commit = obj["commit"].as_str().expect("commit 应是字符串");
    assert_eq!(format!("amberlog {version} ({commit})"), version_line(&f));
}

/// 就绪探测按自己的节拍重写的对象（REQ-AMB-OBS-HEALTH-METRICS 的 `/readyz` 探测），与请求无关，不计入比对。
const READYZ_PROBE: &str = "_system/readyz-probe";

/// 目录 `dir` 下全部文件（递归，就绪探测对象除外）的路径与修改时刻。
fn snapshot(dir: &Path) -> BTreeMap<String, SystemTime> {
    let mut out = BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let e = e.unwrap();
            let meta = e.metadata().unwrap();
            if meta.is_dir() {
                stack.push(e.path());
            } else if !e.path().ends_with(READYZ_PROBE) {
                out.insert(e.path().display().to_string(), meta.modified().unwrap());
            }
        }
    }
    out
}

#[test]
fn obs_version_endpoint_no_object_store() {
    let f = Fixture::new();
    let s = f.start(&[]);
    let before = snapshot(&f.store_dir());
    for _ in 0..10 {
        let r = s.request("GET", "/api/version", &[("Authorization", BEARER)], b"");
        assert_eq!(r.status, 200, "{}", r.text());
    }
    assert_eq!(snapshot(&f.store_dir()), before, "版本端点改动了对象存储");
}

#[test]
fn obs_version_endpoint_needs_credential() {
    let f = Fixture::new();
    let s = f.start(&[("auth.enabled", Some("true"))]);
    let line = version_line(&f);
    let commit = line
        .rsplit_once(" (")
        .map(|(_, c)| c.trim_end_matches(')'))
        .expect("--version 输出应带提交号");
    let semver = line
        .strip_prefix("amberlog ")
        .and_then(|rest| rest.split_once(' '))
        .map(|(v, _)| v)
        .expect("--version 输出应带版本号");
    let rs = [
        s.request("GET", "/api/version", &[], b""),
        s.request(
            "GET",
            "/api/version",
            &[("Authorization", "Bearer wrong")],
            b"",
        ),
    ];
    for r in &rs {
        assert_eq!(r.status, 401, "{}", r.text());
        let text = r.text();
        assert!(!text.contains(semver), "401 的响应体含版本号：{text}");
        assert!(!text.contains(commit), "401 的响应体含提交号：{text}");
    }
}
