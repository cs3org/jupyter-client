import { ILabShell, JupyterFrontEnd, JupyterFrontEndPlugin } from '@jupyterlab/application';
import { IDocumentManager, IDocumentWidgetOpener } from '@jupyterlab/docmanager';
import { IDefaultFileBrowser } from '@jupyterlab/filebrowser';
import { shareIcon, cernboxIcon, spacesIcon } from './icons';
import { SharesWidget } from './shares-widget';
import { SpacesWidget } from './spaces-widget';
import { openEditShareModal } from './share-edit-modal';
import { attachQuotaIndicator } from './quota-widget';
import { DocumentLockTracker } from './locking';
import { trackReadOnlyFolders } from './read-only';

/**
 * The Shares plugin.
 *
 * Adds a sidebar panel showing CERNBox folders shared with and by
 * the user. Clicking a share navigates the default file browser
 * to the corresponding EOS path.
 */
const sharesPlugin: JupyterFrontEndPlugin<void> = {
  id: '@cs3org/cs3-jupyter:shares',
  description: 'Browse CERNBox shared folders from the JupyterLab sidebar',
  autoStart: true,
  requires: [IDefaultFileBrowser, IDocumentManager],
  optional: [ILabShell],
  activate: (
    app: JupyterFrontEnd,
    fileBrowser: IDefaultFileBrowser,
    docManager: IDocumentManager,
    labShell: ILabShell | null
  ) => {
    console.log('[cs3org/cs3-jupyter] Activating shares plugin');

    const widget = new SharesWidget(fileBrowser, app.shell, app.commands, docManager.registry);
    widget.title.icon = shareIcon;

    if (labShell) {
      labShell.add(widget, 'left', { rank: 120 });
    } else {
      app.shell.add(widget, 'left');
    }

    const SHARE_COMMAND = '@cs3org/cs3-jupyter:share-file';

    app.commands.addCommand(SHARE_COMMAND, {
      label: 'Share',
      icon: cernboxIcon,
      execute: () => {
        const item = fileBrowser.selectedItems().next();
        if (item.done || !item.value) return;
        const selected = item.value;
        openEditShareModal({ name: selected.name, path: selected.path }, () => widget.refresh());
      }
    });

    app.contextMenu.addItem({
      command: SHARE_COMMAND,
      selector: '.jp-DirListing-item',
      rank: 5
    });
  }
};

/**
 * The Spaces plugin.
 *
 * Adds a sidebar panel that lists CERNBox Spaces (projects) the user
 * has access to. Clicking a space navigates the default file browser
 * to the corresponding EOS path.
 */
const spacesPlugin: JupyterFrontEndPlugin<void> = {
  id: '@cs3org/cs3-jupyter-client:spaces',
  description: 'Navigate CERNBox Spaces from the JupyterLab sidebar',
  autoStart: true,
  requires: [IDefaultFileBrowser],
  optional: [ILabShell],
  activate: (app: JupyterFrontEnd, fileBrowser: IDefaultFileBrowser, labShell: ILabShell | null) => {
    console.log('[cs3org/cs3-jupyter-client] Activating spaces plugin');

    const widget = new SpacesWidget(fileBrowser, app.shell);
    widget.title.icon = spacesIcon;

    if (labShell) {
      labShell.add(widget, 'left', { rank: 121 });
    } else {
      app.shell.add(widget, 'left');
    }
  }
};

/**
 * The Storage Quota plugin.
 *
 * Attaches a progress bar to the bottom of the default file browser
 * showing the user's CERNBox storage usage.
 */
const quotaPlugin: JupyterFrontEndPlugin<void> = {
  id: '@cs3org/cs3-jupyter-client:quota',
  description: 'CERNBox storage quota indicator in the file browser',
  autoStart: true,
  requires: [IDefaultFileBrowser],
  activate: (app: JupyterFrontEnd, fileBrowser: IDefaultFileBrowser) => {
    console.log('[cs3org/cs3-jupyter-client] Activating quota plugin');
    attachQuotaIndicator(fileBrowser);
  }
};

/**
 * The Document Locking plugin.
 *
 * Notifies the server extension when documents are opened and closed
 * (POST/DELETE /cs3/lock with a per-widget session id) and heartbeats while
 * they stay open, so the CS3 lock on the file is held for exactly as long
 * as someone has it open and released when the last session leaves.
 */
const lockingPlugin: JupyterFrontEndPlugin<void> = {
  id: '@cs3org/cs3-jupyter-client:locking',
  description: 'Hold CS3 locks on open documents via the /cs3/lock endpoint',
  autoStart: true,
  requires: [IDocumentWidgetOpener],
  activate: (app: JupyterFrontEnd, opener: IDocumentWidgetOpener) => {
    console.log('[cs3org/cs3-jupyter-client] Activating locking plugin');

    const tracker = new DocumentLockTracker();
    void tracker.initialize();
    opener.opened.connect((_, widget) => tracker.track(widget));
  }
};

/**
 * The Read-only Folders plugin.
 *
 * Disables creating, uploading, pasting, renaming, deleting and sharing while the
 * default file browser shows a folder the user cannot write to, and shows
 * a note under the breadcrumbs.
 */
const readOnlyPlugin: JupyterFrontEndPlugin<void> = {
  id: '@cs3org/cs3-jupyter-client:read-only',
  description: 'Disable write actions in read-only CERNBox folders',
  autoStart: true,
  requires: [IDefaultFileBrowser],
  activate: (app: JupyterFrontEnd, fileBrowser: IDefaultFileBrowser) => {
    console.log('[cs3org/cs3-jupyter-client] Activating read-only plugin');
    trackReadOnlyFolders(app, fileBrowser);
  }
};

export default [sharesPlugin, spacesPlugin, quotaPlugin, lockingPlugin, readOnlyPlugin];
