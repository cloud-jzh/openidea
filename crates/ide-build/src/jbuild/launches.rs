//! Application launches already waiting on the same Maven build can share its source-set DAG.
//! The reactor lock protects both the selection and publication. No result survives its request.
use super::*;
use ide_core::settings::Settings;
use std::sync::Weak;

#[derive(Default)]
pub(super) struct Queue(Mutex<Vec<Weak<Request>>>);

struct Request {
    dir: PathBuf,
    module: PathBuf,
    include_provided: bool,
    settings: Settings,
    model: BuildModel,
    cancel: CancellationToken,
    result: Mutex<Option<LaunchOutputs>>,
}

struct Member {
    request: Arc<Request>,
    paths: Vec<PathBuf>,
    outputs: HashSet<PathBuf>,
}

#[derive(Default)]
pub(super) struct Batch {
    request: Option<Arc<Request>>,
    peers: Vec<Member>,
    own_outputs: HashSet<PathBuf>,
}

impl JavaBuild<'_> {
    /// Incremental application launch with the project settings used to resolve JDKs and encodings.
    pub fn build_application(
        &self,
        module: &Path,
        include_provided: bool,
        settings: &Settings,
        cancel: &CancellationToken,
        on_event: &(dyn Fn(BuildEvent) + Sync),
    ) -> IdeResult<Built> {
        let target = Target::Launch { module, test: false, include_provided };
        let separate = || self.build(target, BuildKind::Build, cancel, on_event);
        let Some(top @ Reactor::Maven(_)) = self.reactor_of(module) else { return separate() };
        if settings.project_structure.module_settings(self.root, module).is_some_and(|s| !s.jdk.is_empty()) {
            return separate();
        }
        let request = Arc::new(Request {
            dir: model::reactor_dir(self.cache, &top.key()),
            module: module.into(),
            include_provided,
            settings: settings.clone(),
            model: self.model.clone(),
            cancel: cancel.clone(),
            result: Mutex::default(),
        });
        {
            let mut queue = self.service.launches.0.lock().unwrap();
            queue.retain(|entry| entry.strong_count() > 0);
            queue.push(Arc::downgrade(&request));
        }
        let mut nest = Nesting::default();
        nest.launches.request = Some(request);
        let built = self.build_outer(target, BuildKind::Build, cancel, on_event, &mut nest);
        // A sibling may be the only one that failed. Each request gets its own diagnostics then.
        if !nest.launches.peers.is_empty() && !cancel.is_cancelled() {
            return separate();
        }
        built
    }
}

impl Batch {
    pub(super) fn take_result(&self, cancel: &CancellationToken) -> IdeResult<Option<Built>> {
        if cancel.is_cancelled() {
            return Err(IdeError::cancelled());
        }
        Ok(self.request.as_ref().and_then(|r| r.result.lock().unwrap().take()).map(Built::Done))
    }

    pub(super) fn join<'m>(
        &mut self,
        queue: &Queue,
        model: &'m ReactorModel,
        projects: &mut Sets<'m>,
        ignored: &[String],
    ) {
        let Some(own) = &self.request else { return };
        let mut peers = Vec::new();
        queue.0.lock().unwrap().retain(|weak| {
            let Some(peer) = weak.upgrade() else { return false };
            if Arc::ptr_eq(&peer, own) || peer.cancel.is_cancelled() {
                return false;
            }
            if peer.dir != own.dir || peer.settings != own.settings || peer.model != own.model {
                return true;
            }
            peers.push(peer);
            false
        });
        if peers.is_empty() || unsupported(projects, ignored).is_some() {
            return;
        }
        let outputs = |sets: &Sets| sets.iter().map(|(p, t)| p.set(*t).output.clone()).collect();
        self.own_outputs = outputs(projects);
        let mut requested = projects.len();
        let mut seen: HashSet<_> = projects.iter().map(|(p, t)| (&p.dir, *t)).collect();
        for peer in peers {
            let target = Target::Launch { module: &peer.module, include_provided: peer.include_provided, test: false };
            if let Ok((sets, paths)) = select(target, model)
                && unsupported(&sets, ignored).is_none()
            {
                requested += sets.len();
                self.peers.push(Member { request: peer, paths, outputs: outputs(&sets) });
                projects.extend(sets.into_iter().filter(|(p, t)| seen.insert((&p.dir, *t))));
            }
        }
        if !self.peers.is_empty() {
            tracing::info!(
                launches = self.peers.len() + 1,
                requested,
                unique = projects.len(),
                "Java launches sharing a Maven reactor build"
            );
        }
    }

    pub(super) fn finish(&mut self, written: &mut Vec<PathBuf>) {
        if self.peers.is_empty() {
            return;
        }
        let belongs = |p: &Path, dirs: &HashSet<PathBuf>| p.ancestors().any(|d| dirs.contains(d));
        for peer in self.peers.drain(..) {
            let written_classes = written.iter().filter(|p| belongs(p, &peer.outputs)).cloned().collect();
            *peer.request.result.lock().unwrap() =
                Some(LaunchOutputs { class_paths: peer.paths, written_classes, ..Default::default() });
        }
        written.retain(|p| belongs(p, &self.own_outputs));
    }
}
