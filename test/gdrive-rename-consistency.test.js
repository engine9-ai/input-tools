import assert from 'node:assert/strict';
import nodetest from 'node:test';
import GoogleDriveWorker from '../file/GoogleDrive.js';

const { describe, it } = nodetest;

/*
  Fake Drive whose name search lags behind renames (as real Drive's does):
  files.list by name only sees names that have been "indexed"; files.get by id
  is always current.
*/
function fakeDrive(files) {
  const indexed = new Map(files.map((f) => [f.id, f.name]));
  return {
    indexed,
    files: {
      list: async ({ q }) => {
        const folderId = q.match(/^'([^']+)' in parents/)[1];
        const name = q.match(/name = '((?:[^'\\]|\\.)*)'/)?.[1]?.replace(/\\(.)/g, '$1');
        const out = files.filter(
          (f) => !f.trashed && f.parents.includes(folderId) && indexed.get(f.id) === name
        );
        return { data: { files: out.map(({ parents, trashed, ...rest }) => rest) } };
      },
      get: async ({ fileId }) => {
        const f = files.find((x) => x.id === fileId);
        if (!f) throw new Error('File not found');
        return { data: { ...f } };
      },
      update: async ({ fileId, requestBody }) => {
        const f = files.find((x) => x.id === fileId);
        f.name = requestBody.name; // search index is NOT updated
        return { data: { id: f.id, name: f.name, parents: f.parents } };
      },
      delete: async ({ fileId }) => {
        const f = files.find((x) => x.id === fileId);
        f.trashed = true;
      }
    }
  };
}

describe('GoogleDrive rename while name search lags', () => {
  it('renames a file twice in a row when search has not caught up', async () => {
    const files = [{ id: 'f1', name: 'X.csv', parents: ['fold'], trashed: false }];
    const drive = fakeDrive(files);
    const worker = () => {
      const w = new GoogleDriveWorker({ accountId: 'test' });
      w.getClient = async () => drive;
      return w;
    };

    await worker().move({ filename: 'gdrive://fold/X.csv', target: 'gdrive://fold/X.e9ingesting.csv' });
    // a fresh worker instance, as FileUtilities creates per call
    const out = await worker().move({
      filename: 'gdrive://fold/X.e9ingesting.csv',
      target: 'gdrive://fold/X.e9complete.csv'
    });
    assert.equal(out.id, 'f1');
    assert.equal(files[0].name, 'X.e9complete.csv');
  });

  it('still reports a missing file that was never written', async () => {
    const files = [{ id: 'f2', name: 'Y.csv', parents: ['fold'], trashed: false }];
    const w = new GoogleDriveWorker({ accountId: 'test' });
    w.getClient = async () => fakeDrive(files);
    await assert.rejects(
      () => w.move({ filename: 'gdrive://fold/Nope.csv', target: 'gdrive://fold/Nope2.csv' }),
      /No file named Nope.csv found in folder fold/
    );
  });

  it('does not resolve a remembered name once the file was renamed again elsewhere', async () => {
    const files = [{ id: 'f3', name: 'Z.csv', parents: ['fold'], trashed: false }];
    const drive = fakeDrive(files);
    const w = new GoogleDriveWorker({ accountId: 'test' });
    w.getClient = async () => drive;
    await w.move({ filename: 'gdrive://fold/Z.csv', target: 'gdrive://fold/Z.e9ingesting.csv' });
    files[0].name = 'Z.renamed-by-someone.csv';
    assert.equal(await w.findFileId({ folderId: 'fold', file: 'Z.e9ingesting.csv' }), null);
  });
});
