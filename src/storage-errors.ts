import { JupyterFrontEnd } from '@jupyterlab/application';
import { PageConfig } from '@jupyterlab/coreutils';
import { IDefaultFileBrowser } from '@jupyterlab/filebrowser';
import { ServerConnection } from '@jupyterlab/services';

/**
 * HTTP statuses the server answers with when the storage fails every request:
 * it does not accept the login (401), or it cannot be reached (503).
 */
const STORAGE_ERRORS = [401, 503];

const STORAGE_RESTORED = 'Connection to the storage service restored.';

/** How long the "restored" notification stays, in milliseconds. */
const RESTORED_NOTICE_MS = 5000;

const restoredListeners: Array<() => void> = [];

/** Call `listener` each time the storage works again after a storage error. */
export function onStorageRestored(listener: () => void): void {
  restoredListeners.push(listener);
}

/**
 * Show a notification while the file browser cannot use the storage.
 *
 * JupyterLab's file browser only reports a missing folder (404). On these
 * errors the folder would just stop updating, so the server's message is
 * shown instead, once. When a listing works again, it is replaced by a
 * notification that the storage is back.
 */
export function notifyStorageErrors(app: JupyterFrontEnd, fileBrowser: IDefaultFileBrowser): void {
  let shown: { id: Promise<string>; message: string } | null = null;
  // model.refresh(), used when the page loads and by the refresh button,
  // signals `refreshed` even when its listing failed, right after
  // `connectionFailure`. A failure sets this until the current task ends, so
  // that `refreshed` is not taken as a listing that worked.
  let justFailed = false;
  // Whether a listing has worked since the page loaded. Until one has, the
  // file browser is at the top level: opening the preferred folder failed.
  let listed = false;

  const notify = (message: string, type: string, autoClose: number | false): Promise<string> =>
    app.commands.execute('apputils:notify', { message, type, options: { autoClose } });

  const dismiss = (): void => {
    if (shown) {
      void shown.id.then(id => app.commands.execute('apputils:dismiss-notification', { id }));
      shown = null;
    }
  };

  fileBrowser.model.connectionFailure.connect((_, error) => {
    justFailed = true;
    setTimeout(() => {
      justFailed = false;
    });
    if (
      !(error instanceof ServerConnection.ResponseError) ||
      !STORAGE_ERRORS.includes(error.response.status) ||
      shown?.message === error.message
    ) {
      return;
    }
    // A different storage error replaces the one shown, e.g. a rejected login
    // once the storage can be reached again.
    dismiss();
    shown = { id: notify(error.message, 'error', false), message: error.message };
  });

  fileBrowser.model.refreshed.connect(() => {
    if (justFailed) {
      return;
    }
    const firstListing = !listed;
    listed = true;
    if (!shown) {
      return;
    }
    dismiss();
    void notify(STORAGE_RESTORED, 'success', RESTORED_NOTICE_MS);
    restoredListeners.forEach(listener => listener());
    const preferred = PageConfig.getOption('preferredPath');
    if (firstListing && preferred && preferred !== '/') {
      void fileBrowser.model.cd('/' + preferred);
    }
  });
}
