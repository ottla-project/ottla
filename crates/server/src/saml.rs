//! SAML 2.0 sign-in, started here (SP-initiated): the browser is sent to the identity provider with an
//! AuthnRequest and comes back with a signed Response on the assertion consumer service.
//!
//! Only what the provider's signature covers is believed. The signature is checked against the configured
//! certificate, never one found in the message; the signed element is found by position, and its ID must be the
//! only one of that value, so a second, unsigned assertion cannot be slipped in beside it.

use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::sync::{Arc, Mutex};

use aws_lc_rs::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use axum::extract::{Form, Query, State};
use axum::http::header::{CONTENT_TYPE, LOCATION, SET_COOKIE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use roxmltree::{Document, Node};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::auth::{Auth, now, token};
use crate::error::ApiError;
use crate::state::AppState;

const SAMLP: &str = "urn:oasis:names:tc:SAML:2.0:protocol";
const SAML: &str = "urn:oasis:names:tc:SAML:2.0:assertion";
const DSIG: &str = "http://www.w3.org/2000/09/xmldsig#";
const EXC_C14N: &str = "http://www.w3.org/2001/10/xml-exc-c14n#";
const ENVELOPED: &str = "http://www.w3.org/2000/09/xmldsig#enveloped-signature";
const RSA_SHA256: &str = "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256";
const SHA256: &str = "http://www.w3.org/2001/04/xmlenc#sha256";
const SUCCESS: &str = "urn:oasis:names:tc:SAML:2.0:status:Success";
/// Clocks of the two sides may differ by this much.
const SKEW: u64 = 60;
const PENDING_SECS: u64 = 600;
const MAX_PENDING: usize = 10_000;
/// Bounds on a response, which is read before anything vouches for it.
const MAX_XML: usize = 512 * 1024;
const MAX_NODES: u32 = 20_000;
const MAX_DEPTH: usize = 64;
const MAX_NAMESPACES: usize = 32;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SamlConfig {
    /// Where the provider takes an AuthnRequest by redirect.
    pub idp_sso_url: String,
    /// PEM file with the provider's signing certificate; several while it rotates them.
    pub idp_certificate: String,
    /// The provider's own entity ID; checked against the assertion's issuer when set.
    pub idp_entity_id: Option<String>,
    /// This server's name at the provider, and the audience its assertions must be for.
    pub entity_id: String,
    /// `https://<host>/api/auth/saml/acs`, as the browser reaches it.
    pub acs_url: String,
    /// The attribute holding the user's name; the NameID when left out.
    pub username_attribute: Option<String>,
    /// The attribute whose values are the user's groups.
    pub groups_attribute: Option<String>,
}

struct Pending {
    next: String,
    expires: u64,
    /// Hash of the cookie the browser that started this holds, where one could be set.
    browser: Option<String>,
}

pub struct Saml {
    cfg: SamlConfig,
    /// The certificates' RSA public keys.
    keys: Vec<Vec<u8>>,
    /// AuthnRequests sent and not yet answered, by their ID. An answer is taken once.
    pending: Mutex<HashMap<String, Pending>>,
}

#[derive(Debug, PartialEq)]
pub struct Identity {
    pub user: String,
    pub groups: Vec<String>,
    pub in_response_to: String,
}

fn escape(s: &str, attribute: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match (c, attribute) {
            ('&', _) => out.push_str("&amp;"),
            ('<', _) => out.push_str("&lt;"),
            ('>', false) => out.push_str("&gt;"),
            ('"', true) => out.push_str("&quot;"),
            ('\t', true) => out.push_str("&#x9;"),
            ('\n', true) => out.push_str("&#xA;"),
            ('\r', _) => out.push_str("&#xD;"),
            _ => out.push(c),
        }
    }
    out
}

/// The name as written, prefix included.
fn qname<'a>(n: Node<'a, 'a>) -> &'a str {
    let rest = &n.document().input_text()[n.range().start + 1..];
    &rest[..rest.find(|c: char| c.is_whitespace() || c == '/' || c == '>').unwrap_or(rest.len())]
}

fn prefix(qname: &str) -> &str {
    qname.split_once(':').map_or("", |(p, _)| p)
}

/// Exclusive XML canonicalization (without comments) of the subtree at `n`, leaving out `skip`.
/// `rendered` is what the output ancestors have declared: prefix to URI. `depth` is how far down the document may still go.
fn canonical(n: Node, skip: Option<Node>, inclusive: &[&str], rendered: &HashMap<String, String>, depth: usize, out: &mut String) -> Result<(), String> {
    if n.is_text() {
        out.push_str(&escape(n.text().unwrap_or_default(), false));
        return Ok(());
    }
    if n.is_comment() || Some(n) == skip {
        return Ok(());
    }
    if !n.is_element() {
        return Err("a processing instruction in signed XML".into());
    }
    if depth == 0 || n.namespaces().nth(MAX_NAMESPACES).is_some() || inclusive.len() > MAX_NAMESPACES {
        return Err("the XML is nested too deep or declares too many namespaces".into());
    }
    let src = n.document().input_text();
    let name = qname(n);
    let attributes: Vec<(&str, &str, &str, &str)> = n.attributes().map(|a| (a.namespace().unwrap_or(""), a.name(), &src[a.range_qname()], a.value())).collect();
    // Declared here: the prefixes this element and its attributes use, where an ancestor has not said the same.
    let mut used: BTreeSet<&str> = attributes.iter().map(|a| prefix(a.2)).filter(|p| !p.is_empty()).collect();
    used.insert(prefix(name));
    used.extend(inclusive.iter().map(|p| if *p == "#default" { "" } else { *p }));
    let scope: HashMap<&str, &str> = n.namespaces().map(|ns| (ns.name().unwrap_or(""), ns.uri())).collect();
    let mut mine = rendered.clone();
    out.push('<');
    out.push_str(name);
    for p in used {
        // xml: is never declared.
        if p == "xml" {
            continue;
        }
        let uri = match scope.get(p) {
            Some(uri) => *uri,
            None if p.is_empty() => "",
            None if p == prefix(name) || attributes.iter().any(|a| prefix(a.2) == p) => return Err(format!("undeclared prefix {p}")),
            None => continue,
        };
        if rendered.get(p).map_or(uri.is_empty() && p.is_empty(), |r| r == uri) {
            continue;
        }
        out.push_str(&if p.is_empty() { format!(" xmlns=\"{}\"", escape(uri, true)) } else { format!(" xmlns:{p}=\"{}\"", escape(uri, true)) });
        mine.insert(p.to_string(), uri.to_string());
    }
    let mut sorted = attributes;
    sorted.sort_by_key(|a| (a.0, a.1));
    for (_, _, q, value) in sorted {
        out.push_str(&format!(" {q}=\"{}\"", escape(value, true)));
    }
    out.push('>');
    for c in n.children() {
        canonical(c, skip, inclusive, &mine, depth - 1, out)?;
    }
    out.push_str(&format!("</{name}>"));
    Ok(())
}

fn child<'a>(n: Node<'a, 'a>, ns: &str, name: &str) -> Option<Node<'a, 'a>> {
    n.children().find(|c| c.is_element() && c.tag_name().name() == name && c.tag_name().namespace() == Some(ns))
}

fn need<'a>(n: Node<'a, 'a>, ns: &str, name: &str) -> Result<Node<'a, 'a>, String> {
    child(n, ns, name).ok_or_else(|| format!("no {name} in {}", n.tag_name().name()))
}

/// Text nodes only: a comment is not part of what was signed, so it is not part of what is read.
fn text(n: Node) -> String {
    n.children().filter(Node::is_text).filter_map(|c| c.text()).collect::<String>().trim().to_string()
}

fn base64(n: Node) -> Result<Vec<u8>, String> {
    STANDARD.decode(text(n).split_whitespace().collect::<String>()).map_err(|_| format!("{} is not base64", n.tag_name().name()))
}

/// The prefixes an exclusive canonicalization is told to treat as inclusive.
fn inclusive<'a>(method: Node<'a, 'a>) -> Vec<&'a str> {
    child(method, EXC_C14N, "InclusiveNamespaces").and_then(|i| i.attribute("PrefixList")).map(|l| l.split_whitespace().collect()).unwrap_or_default()
}

/// Whether `signature`, a child of `signed`, is the provider's signature over all of `signed`.
fn check(signed: Node, signature: Node, keys: &[Vec<u8>]) -> Result<(), String> {
    let algorithm = |n: Node, want: &str| {
        if n.attribute("Algorithm") == Some(want) { Ok(()) } else { Err(format!("{}: {} is not supported", n.tag_name().name(), n.attribute("Algorithm").unwrap_or("no algorithm"))) }
    };
    let info = need(signature, DSIG, "SignedInfo")?;
    let method = need(info, DSIG, "CanonicalizationMethod")?;
    algorithm(method, EXC_C14N)?;
    algorithm(need(info, DSIG, "SignatureMethod")?, RSA_SHA256)?;
    let mut references = info.children().filter(|c| c.is_element() && c.tag_name().name() == "Reference");
    let (Some(reference), None) = (references.next(), references.next()) else { return Err("the signature must cover exactly one reference".into()) };
    // The reference must be to the element the signature sits in, and nothing else may carry that ID.
    let id = signed.attribute("ID").filter(|id| !id.is_empty()).ok_or("the signed element has no ID")?;
    if reference.attribute("URI") != Some(&format!("#{id}")) || signed.document().descendants().filter(|n| n.attribute("ID") == Some(id)).count() != 1 {
        return Err("the signature does not cover the element it is in".into());
    }
    let mut prefixes = vec![];
    for t in child(reference, DSIG, "Transforms").into_iter().flat_map(|t| t.children()).filter(Node::is_element) {
        match t.attribute("Algorithm") {
            Some(ENVELOPED) => {}
            Some(EXC_C14N) => prefixes = inclusive(t),
            other => return Err(format!("transform {} is not supported", other.unwrap_or("without algorithm"))),
        }
    }
    algorithm(need(reference, DSIG, "DigestMethod")?, SHA256)?;
    let mut body = String::new();
    canonical(signed, Some(signature), &prefixes, &HashMap::new(), MAX_DEPTH, &mut body)?;
    if Sha256::digest(&body).as_slice() != base64(need(reference, DSIG, "DigestValue")?)? {
        return Err("the digest does not match the signed element".into());
    }
    let mut signed_info = String::new();
    canonical(info, None, &inclusive(method), &HashMap::new(), MAX_DEPTH, &mut signed_info)?;
    let value = base64(need(signature, DSIG, "SignatureValue")?)?;
    if keys.iter().any(|k| UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, k).verify(signed_info.as_bytes(), &value).is_ok()) { Ok(()) } else { Err("the signature is not the provider's".into()) }
}

/// Seconds since the epoch of an `xs:dateTime` in UTC, which is what SAML writes.
fn instant(s: &str) -> Option<u64> {
    let b = s.as_bytes();
    if b.len() < 20 || !s.ends_with('Z') || [b[4], b[7], b[10], b[13], b[16]] != *b"--T::" {
        return None;
    }
    let n = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
    let (y, m, d) = (n(0..4)?, n(5..7)?, n(8..10)?);
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let days = era * 146097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719468;
    u64::try_from(days * 86400 + n(11..13)? * 3600 + n(14..16)? * 60 + n(17..19)?).ok()
}

impl Saml {
    pub fn new(cfg: SamlConfig) -> anyhow::Result<Self> {
        use anyhow::Context;
        let pem = std::fs::read(&cfg.idp_certificate).with_context(|| format!("auth.saml.idp_certificate: {}", cfg.idp_certificate))?;
        let mut keys = vec![];
        for p in x509_parser::pem::Pem::iter_from_buffer(&pem) {
            let p = p.with_context(|| format!("{}: not PEM", cfg.idp_certificate))?;
            keys.push(p.parse_x509().with_context(|| format!("{}: not a certificate", cfg.idp_certificate))?.public_key().subject_public_key.data.to_vec());
        }
        anyhow::ensure!(!keys.is_empty(), "{}: no certificate in it", cfg.idp_certificate);
        Ok(Self { cfg, keys, pending: Mutex::default() })
    }

    /// Who a Response says has signed in, once its signature, addressee and validity have been checked.
    pub fn identity(&self, xml: &str, now: u64) -> Result<Identity, String> {
        if xml.len() > MAX_XML {
            return Err("the response is too large".into());
        }
        // No DTD is taken, so there are no entities to expand.
        let doc = Document::parse_with_options(xml, roxmltree::ParsingOptions { nodes_limit: MAX_NODES, ..Default::default() }).map_err(|e| format!("not XML: {e}"))?;
        let root = doc.root_element();
        if root.tag_name().name() != "Response" || root.tag_name().namespace() != Some(SAMLP) {
            return Err("not a SAML response".into());
        }
        let status = child(root, SAMLP, "Status").and_then(|s| child(s, SAMLP, "StatusCode")).and_then(|c| c.attribute("Value")).unwrap_or_default();
        if status != SUCCESS {
            return Err(format!("the provider answered {status}"));
        }
        let mut assertions = root.children().filter(|c| c.is_element() && c.tag_name().name() == "Assertion" && c.tag_name().namespace() == Some(SAML));
        let (Some(assertion), None) = (assertions.next(), assertions.next()) else {
            let encrypted = root.children().any(|c| c.tag_name().name() == "EncryptedAssertion");
            return Err(if encrypted { "encrypted assertions are not supported; turn assertion encryption off at the provider" } else { "the response must hold exactly one assertion" }.into());
        };
        // Signed itself, or inside a signed response.
        match (child(assertion, DSIG, "Signature"), child(root, DSIG, "Signature")) {
            (Some(s), _) => check(assertion, s, &self.keys)?,
            (None, Some(s)) => check(root, s, &self.keys)?,
            (None, None) => return Err("neither the response nor the assertion is signed".into()),
        }

        if let (Some(want), Some(issuer)) = (&self.cfg.idp_entity_id, child(assertion, SAML, "Issuer"))
            && text(issuer) != *want
        {
            return Err(format!("issued by {}, not {want}", text(issuer)));
        }
        let within = |n: Node| {
            let (from, until) = (n.attribute("NotBefore").map(instant), n.attribute("NotOnOrAfter").map(instant));
            match (from, until) {
                (Some(None), _) | (_, Some(None)) => Err("an unreadable time".to_string()),
                (from, until) if from.flatten().is_some_and(|t| now + SKEW < t) || until.flatten().is_some_and(|t| now >= t + SKEW) => Err("the assertion is not valid at this time".to_string()),
                _ => Ok(()),
            }
        };
        let conditions = need(assertion, SAML, "Conditions")?;
        within(conditions)?;
        let audiences: Vec<String> = conditions.descendants().filter(|n| n.tag_name().name() == "Audience" && n.tag_name().namespace() == Some(SAML)).map(text).collect();
        if !audiences.contains(&self.cfg.entity_id) {
            return Err(format!("the assertion is for {audiences:?}, not {}", self.cfg.entity_id));
        }
        let subject = need(assertion, SAML, "Subject")?;
        let confirmation = subject.descendants().find(|n| n.tag_name().name() == "SubjectConfirmationData" && n.tag_name().namespace() == Some(SAML)).ok_or("no SubjectConfirmationData")?;
        within(confirmation)?;
        if confirmation.attribute("Recipient") != Some(&self.cfg.acs_url) {
            return Err(format!("the assertion is addressed to {}", confirmation.attribute("Recipient").unwrap_or("no one")));
        }
        let in_response_to = confirmation.attribute("InResponseTo").filter(|v| !v.is_empty()).ok_or("the assertion answers no request; sign-in must start here")?.to_string();

        let values = |name: &str| -> Vec<String> {
            let statements = assertion.children().filter(|c| c.is_element() && c.tag_name().name() == "AttributeStatement");
            let attribute = statements.flat_map(|s| s.children()).filter(|a| a.is_element() && a.attribute("Name") == Some(name));
            attribute.flat_map(|a| a.children()).filter(|v| v.is_element() && v.tag_name().name() == "AttributeValue").map(text).filter(|v| !v.is_empty()).collect()
        };
        let user = match &self.cfg.username_attribute {
            Some(a) => values(a).into_iter().next().ok_or_else(|| format!("no attribute {a}"))?,
            None => child(subject, SAML, "NameID").map(text).filter(|v| !v.is_empty()).ok_or("no NameID")?,
        };
        Ok(Identity { user, groups: self.cfg.groups_attribute.as_deref().map(values).unwrap_or_default(), in_response_to })
    }

    /// The provider's address with a new AuthnRequest, and that request's ID.
    fn request(&self, now: u64) -> anyhow::Result<(String, String)> {
        let id = format!("_{}", token()?);
        let x = |s: &str| escape(s, true);
        let xml = format!(
            r#"<samlp:AuthnRequest xmlns:samlp="{SAMLP}" xmlns:saml="{SAML}" ID="{id}" Version="2.0" IssueInstant="{}" Destination="{}" ProtocolBinding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST" AssertionConsumerServiceURL="{}"><saml:Issuer>{}</saml:Issuer></samlp:AuthnRequest>"#,
            iso(now),
            x(&self.cfg.idp_sso_url),
            x(&self.cfg.acs_url),
            escape(&self.cfg.entity_id, false)
        );
        // The redirect binding: raw DEFLATE, then base64.
        let mut z = flate2::write::DeflateEncoder::new(vec![], flate2::Compression::default());
        z.write_all(xml.as_bytes())?;
        let mut url = reqwest::Url::parse(&self.cfg.idp_sso_url)?;
        url.query_pairs_mut().append_pair("SAMLRequest", &STANDARD.encode(z.finish()?));
        Ok((url.into(), id))
    }
}

fn iso(secs: u64) -> String {
    let (days, rem) = ((secs / 86400) as i64 + 719468, secs % 86400);
    let (era, doe) = (days.div_euclid(146097), days.rem_euclid(146097));
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    format!("{:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", yoe + era * 400 + i64::from(m <= 2), rem / 3600, rem % 3600 / 60, rem % 60)
}

fn saml(s: &AppState) -> Result<(&crate::auth::FormAuth, &Saml), ApiError> {
    match &s.auth {
        Auth::Form(f) => f.saml.as_ref().map(|x| (f, x)).ok_or_else(|| ApiError::not_found("saml")),
        _ => Err(ApiError::not_found("saml")),
    }
}

fn redirect(to: &str) -> Response {
    (StatusCode::FOUND, [(LOCATION, to.to_string())]).into_response()
}

#[derive(Deserialize)]
pub struct LoginQuery {
    next: Option<String>,
}

/// Sends the browser to the provider.
pub async fn login(State(s): State<Arc<AppState>>, sent: HeaderMap, Query(q): Query<LoginQuery>) -> Result<Response, ApiError> {
    let (f, x) = saml(&s)?;
    let (url, id) = x.request(now()).map_err(|e| ApiError::bad_gateway(format!("saml: {e}")))?;
    let (cookie, browser) = f.sso_start(&sent).map(|(c, b)| (Some(c), Some(b)))?;
    let mut pending = x.pending.lock().unwrap_or_else(|e| e.into_inner());
    pending.retain(|_, p| p.expires > now());
    if pending.len() >= MAX_PENDING {
        return Err(ApiError::bad_gateway("too many sign-ins in progress"));
    }
    pending.insert(id, Pending { next: crate::oidc::safe_next(q.next), expires: now() + PENDING_SECS, browser });
    Ok(crate::oidc::leave(&url, cookie))
}

#[derive(Deserialize)]
pub struct Posted {
    #[serde(rename = "SAMLResponse")]
    response: String,
    /// Set on the second post, the one this server asked for.
    again: Option<String>,
}

/// A page that posts the answer once more. The provider's post is cross-site, so it comes without the cookie
/// that says which browser asked; one from this page is not.
fn again(response: &str) -> Response {
    let value: String = response.chars().filter(|c| c.is_ascii_alphanumeric() || "+/=".contains(*c)).collect();
    const SUBMIT: &str = "document.forms[0].submit()";
    let page = format!(
        r#"<!doctype html><meta charset="utf-8"><title>Signing in</title><form method="post"><input type="hidden" name="SAMLResponse" value="{value}"><input type="hidden" name="again" value="1"><noscript><button>Continue</button></noscript></form><script>{SUBMIT}</script>"#
    );
    // The one inline script of this server, allowed by its hash.
    let policy = format!("frame-ancestors 'none'; script-src 'sha256-{}'; form-action 'self'", STANDARD.encode(Sha256::digest(SUBMIT)));
    ([(CONTENT_TYPE, "text/html; charset=utf-8".to_string()), (axum::http::header::CONTENT_SECURITY_POLICY, policy)], page).into_response()
}

/// The assertion consumer service: where the provider has the browser post its answer.
pub async fn acs(State(s): State<Arc<AppState>>, sent: HeaderMap, Form(posted): Form<Posted>) -> Result<Response, ApiError> {
    let (f, x) = saml(&s)?;
    if posted.again.is_none() && !crate::auth::FormAuth::sso_sent(&sent) {
        return Ok(again(&posted.response));
    }
    let failed = |why: &str| {
        tracing::warn!("saml sign-in: {why}");
        s.audit.record("", "", "Session", "saml_login", "", false);
        Ok(redirect(&format!("{}/login?error=sso", s.base_path)))
    };
    let Some(xml) = STANDARD.decode(posted.response.split_whitespace().collect::<String>()).ok().and_then(|b| String::from_utf8(b).ok()) else { return failed("the response is not base64 text") };
    let who = match x.identity(&xml, now()) {
        Ok(who) => who,
        Err(e) => return failed(&e),
    };
    let Some(p) = x.pending.lock().unwrap_or_else(|e| e.into_inner()).remove(&who.in_response_to).filter(|p| p.expires > now()) else {
        return failed("the response answers no sign-in started here, or one already used");
    };
    if !crate::auth::FormAuth::sso_back(&sent, p.browser.as_deref()) {
        return failed("the response came back to another browser than the one that asked");
    }
    if f.reserved(&who.user) {
        return failed("the name is a user or token name of the configuration");
    }
    s.audit.record(&who.user, "", "Session", "saml_login", "", true);
    let groups = f.more_groups(&who.user, who.groups).await;
    let cookie = f.sign_in(who.user, groups, true)?;
    let mut headers = HeaderMap::new();
    headers.insert(LOCATION, format!("{}{}", s.base_path, p.next).parse().map_err(|_| ApiError::bad_request("next"))?);
    headers.insert(SET_COOKIE, cookie.parse().map_err(|_| ApiError::bad_request("cookie"))?);
    Ok((StatusCode::FOUND, headers).into_response())
}

/// What the provider needs to know about this server.
pub async fn metadata(State(s): State<Arc<AppState>>) -> Result<Response, ApiError> {
    let (_, x) = saml(&s)?;
    let xml = format!(
        r#"<?xml version="1.0"?><md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" entityID="{}"><md:SPSSODescriptor AuthnRequestsSigned="false" WantAssertionsSigned="true" protocolSupportEnumeration="{SAMLP}"><md:AssertionConsumerService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST" Location="{}" index="0" isDefault="true"/></md:SPSSODescriptor></md:EntityDescriptor>"#,
        escape(&x.cfg.entity_id, true),
        escape(&x.cfg.acs_url, true)
    );
    Ok(([(CONTENT_TYPE, "application/samlmetadata+xml")], xml).into_response())
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    const SIGNED_ASSERTION: &str = include_str!("saml/assertion.xml");
    const SIGNED_RESPONSE: &str = include_str!("saml/response.xml");
    const WITH_PREFIX_LIST: &str = include_str!("saml/prefixes.xml");
    const ACS: &str = "https://ottla.example.com/api/auth/saml/acs";

    fn saml(cert: &str, change: impl FnOnce(&mut SamlConfig)) -> Saml {
        let mut cfg = SamlConfig {
            idp_sso_url: "https://idp.example.com/sso?tenant=1".into(),
            idp_certificate: format!("{}/src/saml/{cert}", env!("CARGO_MANIFEST_DIR")),
            idp_entity_id: Some("https://idp.example.com".into()),
            entity_id: "ottla".into(),
            acs_url: ACS.into(),
            username_attribute: None,
            groups_attribute: Some("groups".into()),
        };
        change(&mut cfg);
        Saml::new(cfg).unwrap()
    }

    fn at() -> u64 {
        instant("2026-01-02T03:05:00Z").unwrap()
    }

    fn read(xml: &str) -> Result<Identity, String> {
        saml("idp.crt", |_| ()).identity(xml, at())
    }

    /// The fixtures were signed by signxml, which canonicalizes with libxml2.
    #[test]
    fn believes_what_the_provider_signed() {
        let amy = Identity { user: "amy@example.com".into(), groups: vec!["kafka-admins".into(), r#"R&D "ops" <eu>"#.into()], in_response_to: "_req1".into() };
        for (name, xml) in [("assertion", SIGNED_ASSERTION), ("response", SIGNED_RESPONSE), ("prefix list", WITH_PREFIX_LIST)] {
            assert_eq!(read(xml).as_ref(), Ok(&amy), "{name}");
        }
        assert_eq!(saml("idp.crt", |c| c.username_attribute = Some("uid".into())).identity(SIGNED_ASSERTION, at()).unwrap().user, "amy");
    }

    #[test]
    fn refuses_what_was_not_signed_by_the_provider() {
        let err = |xml: &str| read(xml).unwrap_err();
        assert_eq!(saml("other.crt", |_| ()).identity(SIGNED_ASSERTION, at()).unwrap_err(), "the signature is not the provider's");
        for xml in [SIGNED_ASSERTION, SIGNED_RESPONSE] {
            assert_eq!(err(&xml.replace("amy@example.com", "eve@example.com")), "the digest does not match the signed element");
            assert_eq!(err(&xml.replace("kafka-admins", "kafka-admins ")), "the digest does not match the signed element");
        }
        // The signature removed.
        let start = SIGNED_ASSERTION.find("<ds:Signature").unwrap();
        let end = SIGNED_ASSERTION.find("</ds:Signature>").unwrap() + "</ds:Signature>".len();
        let signature = &SIGNED_ASSERTION[start..end];
        let unsigned = SIGNED_ASSERTION.replace(signature, "");
        assert_eq!(err(&unsigned), "neither the response nor the assertion is signed");

        // Wrapping: a forged assertion beside the signed one, or in its place with the signed one tucked away.
        let a = SIGNED_ASSERTION.find("<saml:Assertion").unwrap();
        let z = SIGNED_ASSERTION.find("</saml:Assertion>").unwrap() + "</saml:Assertion>".len();
        let genuine = &SIGNED_ASSERTION[a..z];
        let forged = genuine.replace(signature, "").replace("amy@example.com", "eve@example.com");
        assert_eq!(err(&SIGNED_ASSERTION.replace(genuine, &format!("{forged}{genuine}"))), "the response must hold exactly one assertion");
        let hidden = format!(r#"<samlp:Extensions xmlns:samlp="{SAMLP}">{genuine}</samlp:Extensions>"#);
        assert_eq!(err(&SIGNED_ASSERTION.replace(genuine, &format!("{hidden}{forged}"))), "neither the response nor the assertion is signed");
        // The forged one carrying the genuine signature, which refers to an ID now used twice.
        let borrowed = genuine.replace("amy@example.com", "eve@example.com");
        assert_eq!(err(&SIGNED_ASSERTION.replace(genuine, &format!("{hidden}{borrowed}"))), "the signature does not cover the element it is in");
        assert_eq!(err(&SIGNED_ASSERTION.replace(genuine, &borrowed)), "the digest does not match the signed element");
        // A signed response does not vouch for an assertion added to it.
        assert!(err(&SIGNED_RESPONSE.replace("</samlp:Response>", &format!("{forged}</samlp:Response>"))).contains("exactly one assertion"));

        assert!(err(&format!("<!DOCTYPE r [<!ENTITY x \"y\">]>{SIGNED_ASSERTION}")).starts_with("not XML"));
        assert!(err(&SIGNED_ASSERTION.replace("rsa-sha256", "rsa-sha1")).contains("not supported"));
    }

    #[tokio::test]
    async fn the_page_that_posts_again_carries_only_base64() {
        let body = axum::body::to_bytes(again("QUJD+/=\"><script>x</script>").into_body(), 1 << 20).await.unwrap();
        assert!(String::from_utf8_lossy(&body).contains(r#"value="QUJD+/=scriptx/script">"#));
    }

    #[test]
    fn reads_only_what_the_signature_covers_and_only_so_much() {
        // A comment is left out of the digest, so it must be left out of the value too.
        for xml in [SIGNED_ASSERTION, SIGNED_RESPONSE] {
            assert_eq!(read(&xml.replace("amy@example.com", "amy<!--.admin-->@example.com")).unwrap().user, "amy@example.com");
            assert_eq!(read(&xml.replace("kafka-admins<", "kafka-admins<!--.root--><")).unwrap().groups[0], "kafka-admins");
        }
        let deep = format!("{}x{}", "<a>".repeat(MAX_DEPTH + 1), "</a>".repeat(MAX_DEPTH + 1));
        let doc = Document::parse(&deep).unwrap();
        assert!(canonical(doc.root_element(), None, &[], &HashMap::new(), MAX_DEPTH, &mut String::new()).is_err());
        let wide = format!("<a {}/>", (0..=MAX_NAMESPACES).map(|i| format!("xmlns:p{i}=\"u{i}\" ")).collect::<String>());
        let doc = Document::parse(&wide).unwrap();
        assert!(canonical(doc.root_element(), None, &[], &HashMap::new(), MAX_DEPTH, &mut String::new()).is_err());
        assert_eq!(read(&" ".repeat(MAX_XML + 1)).unwrap_err(), "the response is too large");
    }

    #[test]
    fn refuses_an_assertion_meant_for_another_time_or_place() {
        let s = saml("idp.crt", |_| ());
        assert_eq!(s.identity(SIGNED_ASSERTION, at() + 3600).unwrap_err(), "the assertion is not valid at this time");
        assert_eq!(s.identity(SIGNED_ASSERTION, at() - 3600).unwrap_err(), "the assertion is not valid at this time");
        assert!(saml("idp.crt", |c| c.entity_id = "another".into()).identity(SIGNED_ASSERTION, at()).unwrap_err().contains("not another"));
        assert!(saml("idp.crt", |c| c.acs_url = "https://evil.example.com/acs".into()).identity(SIGNED_ASSERTION, at()).unwrap_err().contains("addressed to"));
        assert!(saml("idp.crt", |c| c.idp_entity_id = Some("https://other-idp".into())).identity(SIGNED_ASSERTION, at()).unwrap_err().contains("issued by"));
    }

    #[test]
    fn the_request_is_deflated_into_the_redirect() {
        assert_eq!((iso(at()), instant("2000-02-29T00:00:00.123Z"), instant("2026-01-02 03:05:00")), ("2026-01-02T03:05:00Z".to_string(), Some(951_782_400), None));
        let (url, id) = saml("idp.crt", |_| ()).request(at()).unwrap();
        let url = reqwest::Url::parse(&url).unwrap();
        let pairs: HashMap<String, String> = url.query_pairs().into_owned().collect();
        assert_eq!(pairs["tenant"], "1");
        let mut xml = String::new();
        flate2::read::DeflateDecoder::new(STANDARD.decode(&pairs["SAMLRequest"]).unwrap().as_slice()).read_to_string(&mut xml).unwrap();
        let doc = Document::parse(&xml).unwrap();
        let r = doc.root_element();
        assert_eq!(
            (r.attribute("ID"), r.attribute("AssertionConsumerServiceURL"), r.attribute("IssueInstant"), text(r.first_element_child().unwrap())),
            (Some(id.as_str()), Some(ACS), Some("2026-01-02T03:05:00Z"), "ottla".to_string())
        );
    }
}
