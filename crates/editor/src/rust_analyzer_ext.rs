use std::{fs, iter};

use anyhow::Context as _;
use gpui::{
    App, AppContext as _, AsyncApp, Context, Entity, HighlightStyle, Task, TaskExt, Window,
};
use language::{
    Buffer, BufferSnapshot, Capability, HighlightedText, Language, proto::serialize_anchor,
};
use lsp::LanguageServerId;
use multi_buffer::MultiBuffer;
use project::{
    LanguageServerToQuery, Project, ProjectItem,
    lsp_command::location_link_from_proto,
    lsp_store::{
        lsp_ext_command::{DocsUrls, ExpandMacro, ExpandedMacro},
        rust_analyzer_ext::{RUST_ANALYZER_NAME, cancel_flycheck, clear_flycheck, run_flycheck},
    },
};
use rpc::proto;
use text::{BufferId, PointUtf16, ToOffset, ToPointUtf16};
use ui::ActiveTheme as _;
use url::Url;
use util::{ResultExt as _, maybe};

use crate::{
    CancelFlycheck, ClearFlycheck, Editor, EditorEvent, ExpandMacroRecursively, GoToParentModule,
    GotoDefinitionKind, OpenDocs, RunFlycheck, element::register_action, hover_links::HoverLink,
    lsp_ext::find_specific_language_server_in_selection,
};

fn is_rust_language(language: &Language) -> bool {
    language.name() == "Rust"
}

#[derive(PartialEq, Eq)]
pub(super) struct RustModule {
    name: String,
    is_public: bool,
}

impl Editor {
    pub(super) fn refresh_rust_module_path(&mut self, cx: &mut Context<Self>) {
        if !self.lsp_data_enabled() {
            return;
        }
        let request = maybe!({
            let project = self.project.clone()?;
            let buffer = self.buffer.read(cx).as_singleton()?;
            if !buffer
                .read(cx)
                .language()
                .is_some_and(|language| is_rust_language(language))
            {
                return None;
            }
            let server_id = project.read(cx).language_server_id_for_name(
                buffer.read(cx),
                &RUST_ANALYZER_NAME,
                cx,
            )?;
            Some((project.downgrade(), buffer, server_id))
        });
        let Some((project, buffer, server_id)) = request else {
            self.rust_module_path_task = Task::ready(());
            if self.rust_module_path.take().is_some() {
                cx.emit(EditorEvent::BreadcrumbsChanged);
            }
            return;
        };

        let buffer_id = buffer.read(cx).remote_id();
        self.rust_module_path_task = cx.spawn(async move |editor, cx| {
            cx.background_executor()
                .timer(crate::LSP_REQUEST_DEBOUNCE_TIMEOUT)
                .await;
            let Some(project) = project.upgrade() else {
                return;
            };
            let path = rust_module_path(&project, buffer, server_id, cx)
                .await
                .log_err()
                .filter(|path| !path.is_empty())
                .map(|path| (buffer_id, path));
            editor
                .update(cx, |editor, cx| {
                    if editor.rust_module_path != path {
                        editor.rust_module_path = path;
                        cx.emit(EditorEvent::BreadcrumbsChanged);
                    }
                })
                .ok();
        });
    }

    pub(super) fn rust_module_breadcrumb(
        &self,
        buffer_id: BufferId,
        cx: &App,
    ) -> Option<HighlightedText> {
        let (path_buffer_id, modules) = self.rust_module_path.as_ref()?;
        if *path_buffer_id != buffer_id {
            return None;
        }

        let mut text = String::new();
        let mut highlights = Vec::new();
        let colors = cx.theme().colors();
        for module in modules {
            if !text.is_empty() {
                text.push_str("::");
            }
            let start = text.len();
            text.push_str(&module.name);
            let color = if module.is_public {
                colors.text
            } else {
                colors.text_muted
            };
            highlights.push((start..text.len(), HighlightStyle::color(color)));
        }
        Some(HighlightedText {
            text: text.into(),
            highlights,
        })
    }
}

async fn rust_module_path(
    project: &Entity<Project>,
    mut buffer: Entity<Buffer>,
    server_id: LanguageServerId,
    cx: &mut AsyncApp,
) -> anyhow::Result<Vec<RustModule>> {
    let mut modules = Vec::new();
    let mut visited = collections::HashSet::default();
    loop {
        if !visited.insert(buffer.entity_id()) {
            return Ok(Vec::new());
        }
        let links = project
            .update(cx, |project, cx| {
                project.request_lsp(
                    buffer.clone(),
                    LanguageServerToQuery::Other(server_id),
                    project::lsp_store::lsp_ext_command::GoToParentModule {
                        position: PointUtf16::zero(),
                        server_id,
                    },
                    cx,
                )
            })
            .await
            .context("resolve Rust module breadcrumb")?;

        let target = match links.as_slice() {
            [] => break,
            [link] => &link.target,
            _ => return Ok(Vec::new()),
        };
        if target.buffer == buffer
            || target.buffer.read_with(cx, |buffer, _| {
                buffer
                    .file()
                    .is_some_and(|file| file.path().file_name() == Some("Cargo.toml"))
            })
        {
            break;
        }

        buffer = target.buffer.clone();
        buffer
            .read_with(cx, |buffer, _| buffer.parsing_idle())
            .await;
        let Some(declarations) = buffer.read_with(cx, |buffer, _| {
            rust_module_declarations(
                &buffer.snapshot(),
                target.range.start.to_offset(buffer)..target.range.end.to_offset(buffer),
            )
        }) else {
            return Ok(Vec::new());
        };
        modules.extend(declarations);
    }
    modules.reverse();
    Ok(modules)
}

fn rust_module_declarations(
    buffer: &BufferSnapshot,
    name_range: std::ops::Range<usize>,
) -> Option<Vec<RustModule>> {
    let node = buffer.syntax_ancestor(name_range.clone())?;
    let mut declarations =
        iter::successors(Some(node), |node| node.parent()).filter(|node| node.kind() == "mod_item");
    let declaration = declarations.next()?;
    declaration
        .child_by_field_name("name")
        .filter(|name| name.byte_range() == name_range)?;

    // The language server points into the declaring file. Inline parents are in its syntax tree.
    iter::once(declaration)
        .chain(declarations)
        .map(|node| {
            let name = node.child_by_field_name("name")?;
            let visibility = node
                .named_children(&mut node.walk())
                .find(|child| child.kind() == "visibility_modifier");
            Some(RustModule {
                name: buffer.text_for_range(name.byte_range()).collect(),
                is_public: visibility.is_some_and(|visibility| {
                    buffer
                        .text_for_range(visibility.byte_range())
                        .collect::<String>()
                        == "pub"
                }),
            })
        })
        .collect()
}

pub fn apply_related_actions(editor: &Entity<Editor>, window: &mut Window, cx: &mut App) {
    let editor_ref = editor.read(cx);
    let rust_analyzer_running = editor_ref.project().is_some_and(|project| {
        project
            .read(cx)
            .language_server_statuses(cx)
            .any(|(_, status)| status.name == RUST_ANALYZER_NAME)
    });
    if !rust_analyzer_running {
        return;
    }

    register_action(editor, window, cancel_flycheck_action);
    register_action(editor, window, run_flycheck_action);
    register_action(editor, window, clear_flycheck_action);

    if editor_ref
        .buffer()
        .read(cx)
        .all_buffers_iter()
        .filter_map(|buffer| buffer.read(cx).language())
        .any(|language| is_rust_language(language))
    {
        register_action(editor, window, go_to_parent_module);
        register_action(editor, window, expand_macro_recursively);
        register_action(editor, window, open_docs);
    }
}

pub fn go_to_parent_module(
    editor: &mut Editor,
    _: &GoToParentModule,
    window: &mut Window,
    cx: &mut Context<Editor>,
) {
    if editor.selections.count() == 0 {
        return;
    }
    let Some(project) = &editor.project else {
        return;
    };

    let Some((trigger_anchor, _, server_to_query, buffer)) =
        find_specific_language_server_in_selection(
            editor,
            cx,
            is_rust_language,
            RUST_ANALYZER_NAME,
        )
    else {
        return;
    };

    let nav_entry = editor.navigation_entry(editor.selections.newest_anchor().head(), cx);

    let project = project.clone();
    let lsp_store = project.read(cx).lsp_store();
    let upstream_client = lsp_store.read(cx).upstream_client();
    cx.spawn_in(window, async move |editor, cx| {
        let location_links = if let Some((client, project_id)) = upstream_client {
            let buffer_id = buffer.read_with(cx, |buffer, _| buffer.remote_id());

            let request = proto::LspExtGoToParentModule {
                project_id,
                buffer_id: buffer_id.to_proto(),
                position: Some(serialize_anchor(&trigger_anchor)),
                server_id: server_to_query.to_proto(),
            };
            let response = client
                .request(request)
                .await
                .context("lsp ext go to parent module proto request")?;
            futures::future::join_all(
                response
                    .links
                    .into_iter()
                    .map(|link| location_link_from_proto(link, lsp_store.clone(), cx)),
            )
            .await
            .into_iter()
            .collect::<anyhow::Result<_>>()
            .context("go to parent module via collab")?
        } else {
            let buffer_snapshot = buffer.read_with(cx, |buffer, _| buffer.snapshot());
            let position = trigger_anchor.to_point_utf16(&buffer_snapshot);
            project
                .update(cx, |project, cx| {
                    project.request_lsp(
                        buffer,
                        project::LanguageServerToQuery::Other(server_to_query),
                        project::lsp_store::lsp_ext_command::GoToParentModule {
                            position,
                            server_id: server_to_query,
                        },
                        cx,
                    )
                })
                .await
                .context("go to parent module")?
        };

        editor
            .update_in(cx, |editor, window, cx| {
                editor.navigate_to_hover_links(
                    Some(GotoDefinitionKind::Declaration),
                    location_links.into_iter().map(HoverLink::Text).collect(),
                    nav_entry,
                    false,
                    window,
                    cx,
                )
            })?
            .await?;
        anyhow::Ok(())
    })
    .detach_and_log_err(cx);
}

pub fn expand_macro_recursively(
    editor: &mut Editor,
    _: &ExpandMacroRecursively,
    window: &mut Window,
    cx: &mut Context<Editor>,
) {
    let Some(project) = &editor.project else {
        return;
    };
    let Some(workspace) = editor.workspace() else {
        return;
    };

    let Some((trigger_anchor, rust_language, server_to_query, buffer)) =
        find_specific_language_server_in_selection(
            editor,
            cx,
            is_rust_language,
            RUST_ANALYZER_NAME,
        )
    else {
        return;
    };
    let project = project.clone();
    let upstream_client = project.read(cx).lsp_store().read(cx).upstream_client();
    cx.spawn_in(window, async move |_editor, cx| {
        let macro_expansion = if let Some((client, project_id)) = upstream_client {
            let buffer_id = buffer.update(cx, |buffer, _| buffer.remote_id());
            let request = proto::LspExtExpandMacro {
                project_id,
                buffer_id: buffer_id.to_proto(),
                position: Some(serialize_anchor(&trigger_anchor)),
                server_id: server_to_query.to_proto(),
            };
            let response = client
                .request(request)
                .await
                .context("lsp ext expand macro proto request")?;
            ExpandedMacro {
                name: response.name,
                expansion: response.expansion,
            }
        } else {
            let buffer_snapshot = buffer.read_with(cx, |buffer, _| buffer.snapshot());
            let position = trigger_anchor.to_point_utf16(&buffer_snapshot);
            project
                .update(cx, |project, cx| {
                    project.request_lsp(
                        buffer,
                        project::LanguageServerToQuery::Other(server_to_query),
                        ExpandMacro {
                            position,
                            server_id: server_to_query,
                        },
                        cx,
                    )
                })
                .await
                .context("expand macro")?
        };

        if macro_expansion.is_empty() {
            log::info!("Empty macro expansion for position {:?}", trigger_anchor);
            return Ok(());
        }

        let buffer = project
            .update(cx, |project, cx| {
                project.create_buffer(Some(rust_language), false, cx)
            })
            .await?;
        workspace.update_in(cx, |workspace, window, cx| {
            buffer.update(cx, |buffer, cx| {
                buffer.set_text(macro_expansion.expansion, cx);
                buffer.set_capability(Capability::ReadOnly, cx);
            });
            let multibuffer =
                cx.new(|cx| MultiBuffer::singleton(buffer, cx).with_title(macro_expansion.name));
            workspace.add_item_to_active_pane(
                Box::new(cx.new(|cx| {
                    let mut editor = Editor::for_multibuffer(multibuffer, None, window, cx);
                    editor.set_read_only(true);
                    editor
                })),
                None,
                true,
                window,
                cx,
            );
        })
    })
    .detach_and_log_err(cx);
}

pub fn open_docs(editor: &mut Editor, _: &OpenDocs, window: &mut Window, cx: &mut Context<Editor>) {
    if editor.selections.count() == 0 {
        return;
    }
    let Some(project) = &editor.project else {
        return;
    };
    let Some(workspace) = editor.workspace() else {
        return;
    };

    let Some((trigger_anchor, _, server_to_query, buffer)) =
        find_specific_language_server_in_selection(
            editor,
            cx,
            is_rust_language,
            RUST_ANALYZER_NAME,
        )
    else {
        return;
    };

    let project = project.clone();
    let upstream_client = project.read(cx).lsp_store().read(cx).upstream_client();
    cx.spawn_in(window, async move |_editor, cx| {
        let docs_urls = if let Some((client, project_id)) = upstream_client {
            let buffer_id = buffer.read_with(cx, |buffer, _| buffer.remote_id());
            let request = proto::LspExtOpenDocs {
                project_id,
                buffer_id: buffer_id.to_proto(),
                position: Some(serialize_anchor(&trigger_anchor)),
                server_id: server_to_query.to_proto(),
            };
            let response = client
                .request(request)
                .await
                .context("lsp ext open docs proto request")?;
            DocsUrls {
                web: response.web,
                local: response.local,
            }
        } else {
            let buffer_snapshot = buffer.read_with(cx, |buffer, _| buffer.snapshot());
            let position = trigger_anchor.to_point_utf16(&buffer_snapshot);
            project
                .update(cx, |project, cx| {
                    project.request_lsp(
                        buffer,
                        project::LanguageServerToQuery::Other(server_to_query),
                        project::lsp_store::lsp_ext_command::OpenDocs {
                            position,
                            server_id: server_to_query,
                        },
                        cx,
                    )
                })
                .await
                .context("open docs")?
        };

        if docs_urls.is_empty() {
            log::debug!("Empty docs urls for position {:?}", trigger_anchor);
            return Ok(());
        }

        // Check if the local document exists, otherwise fallback to the online document.
        let url = if let Some(local_url) = docs_urls.local
            && let Ok(url) = Url::parse(&local_url)
            && url.scheme() == "file"
            && let Ok(path) = url.to_file_path()
            && cx
                .background_spawn(async move { fs::metadata(path).is_ok() })
                .await
        {
            Some(local_url)
        } else {
            docs_urls.web
        };

        workspace.update(cx, |_workspace, cx| {
            if let Some(url) = url {
                cx.open_url(&url);
            }
        });
        anyhow::Ok(())
    })
    .detach_and_log_err(cx);
}

fn cancel_flycheck_action(
    editor: &mut Editor,
    _: &CancelFlycheck,
    _: &mut Window,
    cx: &mut Context<Editor>,
) {
    let Some(project) = &editor.project else {
        return;
    };
    let multibuffer_snapshot = editor
        .buffer
        .read_with(cx, |buffer, cx| buffer.snapshot(cx));
    let buffer_id = editor
        .selections
        .disjoint_anchors_arc()
        .iter()
        .find_map(|selection| {
            let buffer_id = multibuffer_snapshot
                .anchor_to_buffer_anchor(selection.start)?
                .0
                .buffer_id;
            let project = project.read(cx);
            let entry_id = project
                .buffer_for_id(buffer_id, cx)?
                .read(cx)
                .entry_id(cx)?;
            project.path_for_entry(entry_id, cx)
        });
    cancel_flycheck(project.clone(), buffer_id, cx).detach_and_log_err(cx);
}

fn run_flycheck_action(
    editor: &mut Editor,
    _: &RunFlycheck,
    _: &mut Window,
    cx: &mut Context<Editor>,
) {
    let Some(project) = &editor.project else {
        return;
    };
    let multibuffer_snapshot = editor
        .buffer
        .read_with(cx, |buffer, cx| buffer.snapshot(cx));
    let buffer_id = editor
        .selections
        .disjoint_anchors_arc()
        .iter()
        .find_map(|selection| {
            let buffer_id = multibuffer_snapshot
                .anchor_to_buffer_anchor(selection.head())?
                .0
                .buffer_id;
            let project = project.read(cx);
            let entry_id = project
                .buffer_for_id(buffer_id, cx)?
                .read(cx)
                .entry_id(cx)?;
            project.path_for_entry(entry_id, cx)
        });
    run_flycheck(project.clone(), buffer_id, cx).detach_and_log_err(cx);
}

fn clear_flycheck_action(
    editor: &mut Editor,
    _: &ClearFlycheck,
    _: &mut Window,
    cx: &mut Context<Editor>,
) {
    let Some(project) = &editor.project else {
        return;
    };
    let multibuffer_snapshot = editor
        .buffer
        .read_with(cx, |buffer, cx| buffer.snapshot(cx));
    let buffer_id = editor
        .selections
        .disjoint_anchors_arc()
        .iter()
        .find_map(|selection| {
            let buffer_id = multibuffer_snapshot
                .anchor_to_buffer_anchor(selection.head())?
                .0
                .buffer_id;
            let project = project.read(cx);
            let entry_id = project
                .buffer_for_id(buffer_id, cx)?
                .read(cx)
                .entry_id(cx)?;
            project.path_for_entry(entry_id, cx)
        });
    clear_flycheck(project.clone(), buffer_id, cx).detach_and_log_err(cx);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use gpui::{Focusable as _, TestAppContext};
    use language::FakeLspAdapter;
    use lsp::{LocationLink, Position, Range, Uri};
    use project::lsp_store::lsp_ext_command::LspGoToParentModule;
    use serde_json::json;

    use super::*;
    use crate::{editor_tests::init_test, test::editor_lsp_test_context::EditorLspTestContext};

    #[gpui::test]
    async fn test_rust_module_breadcrumb(cx: &mut TestAppContext) {
        init_test(cx, |_| {});

        let mut cx = EditorLspTestContext::new_with_adapter(
            Arc::into_inner(language::rust_lang()).expect("owned test language"),
            FakeLspAdapter {
                name: "rust-analyzer",
                ..Default::default()
            },
            cx,
        )
        .await;

        let directory = EditorLspTestContext::root_path().join("dir");
        let fs = cx.read(|app| cx.workspace.read(app).app_state().fs.clone());
        fs.as_fake()
            .insert_tree(
                &directory,
                json!({
                    "Cargo.toml": "[package]\nname = \"sample\"\nversion = \"0.0.0\"",
                    "lib.rs": "pub(crate) mod internal { pub mod outer; }",
                    "internal": {
                        "outer.rs": "#[path = \"../file.rs\"]\nmod renamed;",
                    },
                }),
            )
            .await;

        let leaf = cx.buffer_lsp_url.clone();
        let parent = Uri::from_file_path(directory.join("internal/outer.rs")).expect("parent URI");
        let root = Uri::from_file_path(directory.join("lib.rs")).expect("root URI");
        let manifest = Uri::from_file_path(directory.join("Cargo.toml")).expect("manifest URI");
        let _requests =
            cx.lsp
                .set_request_handler::<LspGoToParentModule, _, _>(move |params, _| {
                    let (target_uri, range) = if params.text_document.uri == leaf {
                        (
                            parent.clone(),
                            Range::new(Position::new(1, 4), Position::new(1, 11)),
                        )
                    } else if params.text_document.uri == parent {
                        (
                            root.clone(),
                            Range::new(Position::new(0, 34), Position::new(0, 39)),
                        )
                    } else {
                        assert_eq!(params.text_document.uri, root);
                        (manifest.clone(), Range::default())
                    };
                    async move {
                        Ok(Some(vec![LocationLink {
                            origin_selection_range: None,
                            target_uri,
                            target_range: range,
                            target_selection_range: range,
                        }]))
                    }
                });

        cx.set_state("pub struct Thˇing;");
        cx.update(|window, cx| window.blur(cx));
        cx.update_editor(|editor, window, cx| window.focus(&editor.focus_handle(cx), cx));
        cx.run_until_parked();
        cx.executor()
            .advance_clock(crate::LSP_REQUEST_DEBOUNCE_TIMEOUT);
        cx.run_until_parked();
        cx.update_editor(|editor, _, cx| {
            let breadcrumbs = editor.breadcrumbs_inner(cx).expect("editor breadcrumbs");
            let [file, module, symbol] = breadcrumbs.as_slice() else {
                panic!("expected three breadcrumbs, got {breadcrumbs:?}")
            };
            assert!(file.text.ends_with("file.rs"));
            assert_eq!(module.text.as_ref(), "internal::outer::renamed");
            let non_public = HighlightStyle::color(cx.theme().colors().text_muted);
            assert_eq!(
                module.highlights,
                vec![
                    (0..8, non_public),
                    (10..15, HighlightStyle::color(cx.theme().colors().text)),
                    (17..24, non_public),
                ],
            );
            assert_eq!(symbol.text.as_ref(), "pub struct Thing");
        });
    }
}
