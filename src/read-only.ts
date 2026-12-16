import { JupyterFrontEnd } from '@jupyterlab/application';
import { FileBrowser, Uploader } from '@jupyterlab/filebrowser';
import { PanelLayout, Widget } from '@lumino/widgets';
import { PACKAGE_NAME, LOG_PREFIX } from './constants';

/**
 * Commands that create a file in their `cwd` argument, or in the folder
 * the file browser shows when they get none. The launcher runs them
 * without checking whether they are enabled, so they are also checked
 * when they run.
 */
const CREATE_COMMANDS = new Set([
  'notebook:create-new',
  'fileeditor:create-new',
  'fileeditor:create-new-markdown-file'
]);

/**
 * Commands that write into the folder the file browser shows. They stay
 * available elsewhere, but are disabled while that folder is read-only.
 */
const WRITE_COMMANDS = new Set([
  ...CREATE_COMMANDS,
  'filebrowser:create-new-directory',
  'filebrowser:create-new-file',
  'filebrowser:create-new-markdown-file',
  'filebrowser:cut',
  'filebrowser:delete',
  'filebrowser:duplicate',
  'filebrowser:paste',
  'filebrowser:rename',
  // Sharing again needs more than read access, so a "Can view" share
  // cannot be shared on.
  `${PACKAGE_NAME}:share-file`
]);

const CSS = {
  banner: 'swan-readonly-banner'
} as const;

/**
 * Disable the write actions of the file browser while it shows a folder
 * the user can only read, such as a share with the "Can view" role, and
 * say so under the breadcrumbs.
 *
 * The server reports this as `writable: false` on the folder. Without
 * this, JupyterLab keeps every action enabled and the user only finds out
 * from the 403 after trying.
 */
export function trackReadOnlyFolders(app: JupyterFrontEnd, fileBrowser: FileBrowser): void {
  const { commands } = app;
  let readOnly = false;

  // Lumino has no way to add a condition to a command registered by
  // another plugin, so wrap the registry's check. Menus, toolbar buttons
  // and keyboard shortcuts all go through it.
  const isEnabled = commands.isEnabled.bind(commands);
  commands.isEnabled = (id, args) => !(readOnly && WRITE_COMMANDS.has(id)) && isEnabled(id, args);

  const canWrite = async (cwd: unknown): Promise<boolean> => {
    if (typeof cwd !== 'string' || cwd === fileBrowser.model.path) {
      return !readOnly;
    }
    try {
      const model = await app.serviceManager.contents.get(cwd, { content: false });
      return model.writable;
    } catch {
      // Let the server decide.
      return true;
    }
  };

  // The launcher shows the error in a dialog, instead of the 403.
  const execute = commands.execute.bind(commands);
  commands.execute = async (id, args) => {
    if (CREATE_COMMANDS.has(id) && !(await canWrite(args?.cwd))) {
      throw new Error('This folder is read-only, so you cannot create files in it.');
    }
    return execute(id, args);
  };

  const banner = new Widget();
  banner.addClass(CSS.banner);
  banner.node.textContent = 'Read-only folder: you can open and download files, but not change them.';
  banner.hide();
  const layout = fileBrowser.layout as PanelLayout;
  const crumbs = layout.widgets.findIndex(w => w.hasClass('jp-BreadCrumbs'));
  layout.insertWidget(crumbs + 1, banner);

  const setReadOnly = (value: boolean) => {
    if (value === readOnly) {
      return;
    }
    readOnly = value;
    banner.setHidden(!readOnly);
    // Also blocks dropping files from the desktop onto the listing.
    fileBrowser.allowFileUploads = !readOnly;
    // The upload button only reads allowFileUploads when it is created.
    for (const widget of fileBrowser.toolbar.children()) {
      if (widget instanceof Uploader) {
        widget.enabled = !readOnly;
      }
    }
    commands.notifyCommandChanged();
  };

  const update = async () => {
    const path = fileBrowser.model.path;
    try {
      const model = await app.serviceManager.contents.get(path, { content: false });
      // Ignore the answer if the user has moved on in the meantime.
      if (path === fileBrowser.model.path) {
        setReadOnly(!model.writable);
      }
    } catch (err) {
      console.warn(`${LOG_PREFIX} Could not check if folder is writable`, err);
      setReadOnly(false);
    }
  };

  fileBrowser.model.pathChanged.connect(update);
  fileBrowser.model.restored.then(update);
}
