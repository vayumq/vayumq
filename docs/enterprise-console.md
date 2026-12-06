# Enterprise console: the seam

The community console (`vayu start --console` and `vayu console`) is complete on its own:
multi-cluster, Settings, message browser with live tail and filters, produce, offset reset
with a dry-run preview, topic config editing, delete records and group offsets, partition
moves, a diagnostics bundle, ACL editor, brokers, data masking. It contains
no enterprise features and no license checks.

This page describes the one place where an enterprise build plugs in, and what we plan to
build there. Nothing here is shipped yet.

## The seam

`src/console.rs` defines one trait. Every method has a do-nothing default, so the community
build passes `ext: None` and behaves exactly as described in the README.

```rust
pub trait Extension: Send + Sync {
    fn features(&self) -> Value;                                   // merged into GET /api/features
    fn handle(&self, req: ExtRequest) -> BoxFut<'_, Option<ExtReply>>; // everything under /ext/...
    fn allow(&self, principal: Option<&str>, action: &str, cluster: &str, target: &str) -> Option<bool>;
    fn audit(&self, principal: Option<&str>, action: &str, cluster: &str, target: &str, ok: bool);
}
```

It is passed in `console::Opts { ext: Some(Arc::new(MyExtension)), .. }`; `src/main.rs` is the
only caller that builds `Opts`.

| Hook | Called when | What the console does with it |
|---|---|---|
| `features()` | `GET /api/features`, once per page load | `edition`, extra `nav` items (`{id, label, path}`) shown in the sidebar, extra `login_methods` (`{id, label, url}`) shown as buttons on the login page, and `enterprise: {sso, rbac, audit, fleet}` flags that turn the Settings → Access rows from "Enterprise" to "On". |
| `handle()` | any request to `/ext/...` | The extension answers with status, body, an optional redirect (`location`) and an optional `login` principal. `login` starts a normal console session (HttpOnly, SameSite=Strict cookie), which is how an OIDC callback signs someone in. Returning `None` gives a 404. |
| `allow()` | before every change, after the community checks (writes allowed for the cluster, Kafka ACLs on the built-in broker) | `Some(false)` refuses with 403, `Some(true)` or `None` lets the change through. It can only narrow access: the community checks still apply. |
| `audit()` | after every change, successful or not | Fire-and-forget. The community build writes the same facts to the log as `console audit: ...` lines. |

Action names passed to `allow()` and `audit()`: `topic.create`, `topic.delete`, `topic.produce`,
`topic.configs`, `topic.partitions`, `topic.delete_records`, `topic.reassign`, `group.reset`,
`group.delete`, `group.offsets_delete`, `acl.create`, `acl.delete`, `settings.edit`. `cluster` is the cluster id from Settings (`local` for the built-in broker);
`target` is the topic, group or ACL principal.

Reads (lists, messages, previews including the offset-reset dry run) are not passed through
`allow()` today. Per-topic read restriction would add a `topic.read` action at the same call
site.

What the seam deliberately does not do: it never sees cluster passwords (they stay in the
console's settings file), and it cannot change the masking rules, which are applied on the
server before any response leaves.

## Planned enterprise console features

One-line descriptions, matching what Settings → Access shows today.

- **Single sign-on (OIDC).** Sign in with Okta, Microsoft Entra ID, Google or Keycloak instead
  of console passwords. Built on `handle()` (redirect and callback) and `features().login_methods`.
- **Roles (RBAC).** Viewer, operator and admin per cluster and per topic prefix, mapped from
  identity-provider groups. Built on `allow()`.
- **Audit log.** A searchable record of who changed what, on which cluster, and when, with
  export. Built on `audit()` plus an extra screen from `features().nav`.
- **Fleet view.** Many clusters' health on one page, with alerts on lag and under-replicated
  partitions. An extra screen from `features().nav`, reading the same per-cluster APIs.
- **Masking policies per role.** Different rules for viewers and admins, on top of the
  community masking rules.

## Community features that stay community

Everything the console does today stays in the open build: multi-cluster, all Settings tabs,
data masking, message search and export, offset reset, ACL and config editing, local console
users with login. Enterprise adds identity, roles, audit and fleet features for teams; it never
takes away a feature from a single operator.
