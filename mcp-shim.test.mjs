import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, execFile } from 'node:child_process';
import { createServer } from 'node:http';
import { createServer as createSocketServer } from 'node:net';
import { mkdtemp, writeFile, readFile, rm } from 'node:fs/promises';
import { rmSync } from 'node:fs';
import { gzipSync } from 'node:zlib';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const SHIM = join(dirname(fileURLToPath(import.meta.url)), 'mcp-shim.mjs');

// A stand-in for `/mcp`. `reply` returning undefined models the real endpoint's 202-with-no-body,
// which is what it answers a notification with. `files` is the byte route beside it, keyed by
// attachment id; an id that is not in it answers 404 with an HTML page, as the real one does.
const ATTACHMENT_PATH = '/mcp/attachment/';
async function upstream(reply, files = new Map()) {
    const received = [];
    const fetched = [];
    const server = createServer((req, res) => {
        if (req.url.startsWith(ATTACHMENT_PATH)) {
            // `raw` is the segment as it went over the wire, `id` is what a real server would
            // decode it to; a test about escaping needs to tell those two apart.
            const raw = req.url.slice(ATTACHMENT_PATH.length);
            const id = decodeURIComponent(raw);
            fetched.push({ id, raw, headers: req.headers });
            const file = files.get(id);
            if (file === undefined) {
                res.writeHead(404, { 'content-type': 'text/html' });
                res.end(`<html>${'x'.repeat(3000)}</html>`);
                return;
            }
            res.writeHead(file.status ?? 200, {
                'content-type': file.contentType ?? 'application/octet-stream',
                ...(file.filename !== undefined
                    ? { 'content-disposition': `attachment; filename="${file.filename}"` }
                    : {}),
                ...(file.location ? { location: file.location } : {}),
                ...(file.encoding
                    ? { 'content-encoding': file.encoding, 'content-length': file.body.length }
                    : {}),
            });
            res.end(file.body);
            return;
        }
        let body = '';
        req.on('data', (chunk) => {
            body += chunk;
        });
        req.on('end', () => {
            // A request that is not JSON-RPC answers 404 rather than throwing. Left to throw, it
            // takes the whole stand-in down with an uncaughtException, and the test that provoked it
            // fails before reaching its assertions - which reads as the assertion having run.
            let message;
            try {
                message = JSON.parse(body);
            } catch {
                res.writeHead(404, { 'content-type': 'text/plain' });
                res.end('no such thing here');
                return;
            }
            received.push({ message, headers: req.headers });
            const answer = reply(message);
            if (answer === undefined) {
                res.writeHead(202).end();
                return;
            }
            res.writeHead(200, { 'content-type': 'application/json' });
            res.end(JSON.stringify(answer));
        });
    });
    await new Promise((done) => server.listen(0, '127.0.0.1', done));
    return {
        received,
        fetched,
        url: `http://127.0.0.1:${server.address().port}/mcp`,
        close: () => new Promise((done) => server.close(done)),
    };
}

// A raw upstream, because a response has to be able to promise a content-length and then vanish.
// `respond` is called once per complete request with the socket and that request's index.
async function socketUpstream(respond) {
    let seen = 0;
    const server = createSocketServer((socket) => {
        let buffer = '';
        socket.on('error', () => {});
        socket.on('data', (chunk) => {
            buffer += chunk;
            const head = buffer.indexOf('\r\n\r\n');
            if (head < 0) return;
            const length = Number(/content-length: *(\d+)/i.exec(buffer)?.[1] ?? 0);
            if (buffer.length < head + 4 + length) return;
            buffer = '';
            respond(socket, seen++);
        });
    });
    await new Promise((done) => server.listen(0, '127.0.0.1', done));
    return {
        url: `http://127.0.0.1:${server.address().port}/mcp`,
        close: () => new Promise((done) => server.close(done)),
    };
}

// Reaping belongs here rather than in each test's cleanup: a run that is killed or abandoned never
// reaches its cleanup, and those are exactly the runs that strand a shim process for good.
const spawned = new Set();
function reap() {
    for (const child of spawned) child.kill('SIGKILL');
    spawned.clear();
}
process.on('exit', reap);
for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
    process.on(signal, () => {
        reap();
        process.exit(1);
    });
}

function startShim(url) {
    const child = spawn(process.execPath, [SHIM], {
        env: { ...process.env, BUSYMAIL_MCP_URL: url, BUSYMAIL_TOKEN: 'example-token-value' },
        stdio: ['pipe', 'pipe', 'pipe'],
    });
    spawned.add(child);
    child.on('exit', () => spawned.delete(child));
    const pending = new Map();
    const out = [];
    let buffer = '';
    let stderr = '';
    child.stderr.on('data', (chunk) => {
        stderr += chunk;
    });
    // A shim that dies would otherwise leave every request pending until --test-timeout expires,
    // reporting a timeout rather than the exit code and stderr that explain it.
    let exited = null;
    child.on('exit', (code) => {
        exited = code;
        for (const settle of pending.values()) {
            settle.reject(new Error(`shim exited with ${code}: ${stderr.trim()}`));
        }
        pending.clear();
    });
    child.stdout.on('data', (chunk) => {
        buffer += chunk;
        let cut;
        while ((cut = buffer.indexOf('\n')) >= 0) {
            const line = buffer.slice(0, cut);
            buffer = buffer.slice(cut + 1);
            if (!line.trim()) continue;
            const message = JSON.parse(line);
            out.push(message);
            const settle = pending.get(message.id);
            if (settle) {
                pending.delete(message.id);
                settle.resolve(message);
            }
        }
    });
    return {
        out,
        request(message) {
            const answered = new Promise((resolve, reject) =>
                pending.set(message.id, { resolve, reject }),
            );
            child.stdin.write(`${JSON.stringify(message)}\n`);
            return answered;
        },
        notify(message) {
            child.stdin.write(`${JSON.stringify(message)}\n`);
        },
        send(raw) {
            child.stdin.write(`${raw}\n`);
        },
        stop() {
            if (exited !== null) return Promise.resolve(exited);
            child.stdin.end();
            return new Promise((done) => {
                // A shim wedged in a blocking read never exits on its own, and waiting on it would
                // hang the whole file instead of failing the one test that wedged it.
                const forced = setTimeout(() => child.kill('SIGKILL'), 2000);
                child.on('exit', (code) => {
                    clearTimeout(forced);
                    done(code);
                });
            });
        },
    };
}

function call(id, name, args) {
    return { jsonrpc: '2.0', id, method: 'tools/call', params: { name, arguments: args } };
}

const OK = (message) => ({
    jsonrpc: '2.0',
    id: message.id,
    result: { content: [{ type: 'text', text: 'ok' }] },
});

// The `send_email` entry as the server really advertises it, plus a second tool that stands for
// everything the shim must leave alone.
function toolsListResult(message) {
    return {
        jsonrpc: '2.0',
        id: message.id,
        result: {
            tools: [
                {
                    name: 'list_feed',
                    inputSchema: { type: 'object', properties: { limit: { type: 'integer' } } },
                },
                {
                    name: 'send_email',
                    inputSchema: {
                        type: 'object',
                        properties: {
                            to: { type: 'string' },
                            attachments: {
                                type: 'array',
                                description: 'Files to attach, each with its bytes inline as base64.',
                                items: {
                                    type: 'object',
                                    properties: {
                                        filename: { type: 'string' },
                                        content_type: { type: 'string' },
                                        content_base64: { type: 'string' },
                                    },
                                    required: ['filename', 'content_base64'],
                                    additionalProperties: false,
                                },
                            },
                        },
                        required: ['to'],
                    },
                },
            ],
        },
    };
}

async function withFile(t, bytes, name = 'statement.pdf') {
    const dir = await mkdtemp(join(tmpdir(), 'bm-shim-'));
    const path = join(dir, name);
    await writeFile(path, bytes);
    t.after(() => rm(dir, { recursive: true, force: true }));
    return path;
}

test('an attachment path forwards as base64 of the bytes on disk', async (t) => {
    const up = await upstream(OK);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });
    // Bytes that are not valid UTF-8, so a shim that reads the file as text fails here.
    const bytes = Buffer.from([0x25, 0x50, 0x44, 0x46, 0x00, 0xff, 0xfe, 0x0a]);
    const path = await withFile(t, bytes);

    await shim.request(
        call(1, 'send_email', {
            to: 'a@x.com',
            subject: 's',
            body: 'b',
            attachments: [{ filename: 'statement.pdf', content_type: 'application/pdf', path }],
        }),
    );

    const sent = up.received.at(-1).message.params.arguments.attachments[0];
    assert.equal(sent.content_base64, bytes.toString('base64'));
    assert.equal(sent.path, undefined);
    assert.equal(sent.filename, 'statement.pdf');
    assert.equal(sent.content_type, 'application/pdf');
});

test('an attachment already carrying content_base64 is forwarded untouched', async (t) => {
    const up = await upstream(OK);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });
    const attachment = {
        filename: 'note.txt',
        content_type: 'text/plain',
        content_base64: 'aGVsbG8=',
    };

    await shim.request(call(1, 'send_email', { to: 'a@x.com', attachments: [attachment] }));

    assert.deepEqual(up.received.at(-1).message.params.arguments.attachments, [attachment]);
});

test('tools/list advertises path, stops demanding content_base64, and leaves other tools alone', async (t) => {
    const up = await upstream(toolsListResult);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const answer = await shim.request({ jsonrpc: '2.0', id: 1, method: 'tools/list' });

    const tools = answer.result.tools;
    const items = tools.find((tool) => tool.name === 'send_email').inputSchema.properties.attachments
        .items;
    assert.equal(items.properties.path.type, 'string');
    assert.deepEqual(items.required, ['filename']);
    assert.deepEqual(
        tools.find((tool) => tool.name === 'list_feed'),
        toolsListResult({ id: 1 }).result.tools[0],
    );
});

test('an unreadable path is reported to the model and the shim keeps serving', async (t) => {
    const up = await upstream(OK);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const failed = await shim.request(
        call(1, 'send_email', {
            to: 'a@x.com',
            attachments: [{ filename: 'gone.pdf', path: '/nonexistent/gone.pdf' }],
        }),
    );

    assert.equal(failed.result.isError, true);
    assert.match(failed.result.content[0].text, /\/nonexistent\/gone\.pdf/);
    assert.equal(up.received.length, 0, 'a file it could not read must not reach the server');

    const after = await shim.request(call(2, 'send_email', { to: 'a@x.com' }));
    assert.equal(after.result.isError, undefined);
});

test('a tool the shim has never heard of forwards and returns verbatim', async (t) => {
    const up = await upstream((message) => ({
        jsonrpc: '2.0',
        id: message.id,
        result: { content: [{ type: 'text', text: 'from the future' }], structuredContent: { n: 7 } },
    }));
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });
    const args = { path: '/etc/hosts', attachments: [{ path: '/etc/hosts' }], deep: { k: [1, 2] } };

    const answer = await shim.request(call(1, 'a_tool_added_after_this_shim_shipped', args));

    assert.deepEqual(up.received.at(-1).message.params.arguments, args);
    assert.deepEqual(answer.result, {
        content: [{ type: 'text', text: 'from the future' }],
        structuredContent: { n: 7 },
    });
});

test('a notification is forwarded and answers nothing on stdout', async (t) => {
    const up = await upstream((message) => (message.id === undefined ? undefined : OK(message)));
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    shim.notify({ jsonrpc: '2.0', method: 'notifications/initialized' });
    const answer = await shim.request({ jsonrpc: '2.0', id: 1, method: 'tools/list' });

    assert.equal(answer.id, 1);
    assert.equal(shim.out.length, 1, 'the notification must not produce a line of its own');
    assert.equal(up.received[0].message.method, 'notifications/initialized');
});

test('a response that dies mid-body is reported and the shim keeps serving', async (t) => {
    // fetch() settles as soon as the headers land, so a body that never arrives rejects long after
    // the request looked like it had succeeded.
    const up = await socketUpstream((socket, index) => {
        if (index === 0) {
            socket.write(
                'HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 400\r\n\r\n',
            );
            socket.write('{"jsonrpc"');
            socket.destroy();
            return;
        }
        const body = JSON.stringify({ jsonrpc: '2.0', id: 2, result: { tools: [] } });
        socket.write(
            `HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: ${body.length}\r\n\r\n${body}`,
        );
    });
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const failed = await shim.request({ jsonrpc: '2.0', id: 1, method: 'tools/list' });
    assert.equal(failed.result.isError, true);
    assert.equal(failed.id, 1);

    // The whole point: one bad response must not take every other tool down with it. The server
    // listed nothing, so what comes back is exactly what the shim adds on its own.
    const after = await shim.request({ jsonrpc: '2.0', id: 2, method: 'tools/list' });
    assert.equal(after.result.isError, undefined);
    assert.deepEqual(
        after.result.tools.map((tool) => tool.name),
        ['download_attachment'],
    );
});

test('an attachment carrying both a path and bytes is refused rather than one silently winning', async (t) => {
    const up = await upstream(OK);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });
    const path = await withFile(t, Buffer.from('on disk'));

    const answer = await shim.request(
        call(1, 'send_email', {
            to: 'a@x.com',
            attachments: [{ filename: 'x.txt', path, content_base64: 'aW5saW5l' }],
        }),
    );

    assert.equal(answer.result.isError, true);
    assert.match(answer.result.content[0].text, /x\.txt/);
    assert.equal(up.received.length, 0, 'an ambiguous attachment must not be sent either way');
});

test('a path with no bytes behind it is reported instead of hanging', async (t) => {
    const up = await upstream(OK);
    const shim = startShim(up.url);
    const dir = await mkdtemp(join(tmpdir(), 'bm-shim-'));
    t.after(async () => {
        await shim.stop();
        await up.close();
        await rm(dir, { recursive: true, force: true });
    });
    // A FIFO blocks readFile until someone writes to it, so the model would wait forever.
    const fifo = join(dir, 'pipe.pdf');
    await new Promise((done, fail) =>
        execFile('mkfifo', [fifo], (error) => (error ? fail(error) : done())),
    );

    const answer = await shim.request(
        call(1, 'send_email', { to: 'a@x.com', attachments: [{ filename: 'pipe.pdf', path: fifo }] }),
    );

    assert.equal(answer.result.isError, true);
    assert.match(answer.result.content[0].text, /not a regular file/);
    // A model that guessed the path cannot tell which one it guessed wrong without seeing it back.
    assert.match(answer.result.content[0].text, new RegExp(fifo.replace(/\./g, '\\.')));
    assert.equal(up.received.length, 0);
});

test('a line that is not JSON is answered rather than dropped', async (t) => {
    const up = await upstream(OK);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    shim.notify({ jsonrpc: '2.0', method: 'notifications/initialized' });
    await new Promise((settle) => setTimeout(settle, 50));
    const before = shim.out.length;
    shim.send('{"jsonrpc":"2.0","id":1,"method":');
    // A client that gets nothing back for a request it sent waits on it forever.
    await new Promise((settle) => setTimeout(settle, 250));

    const answered = shim.out.slice(before);
    assert.equal(answered.length, 1, 'exactly one answer to the bad line');
    assert.equal(answered[0].error.code, -32700);
});

test('a tools/list the shim cannot patch is reported and the shim keeps serving', async (t) => {
    // advertisePath runs synchronously outside every try in handle(), and `tools` being an object
    // rather than an array throws there, so this is the one path that still ends the process.
    const up = await upstream((message) =>
        message.id === 1
            ? { jsonrpc: '2.0', id: 1, result: { tools: { send_email: {} } } }
            : { jsonrpc: '2.0', id: 2, result: { tools: [] } },
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const failed = await shim.request({ jsonrpc: '2.0', id: 1, method: 'tools/list' });
    assert.equal(failed.result.isError, true);

    const after = await shim.request({ jsonrpc: '2.0', id: 2, method: 'tools/list' });
    assert.equal(after.result.isError, undefined);
    assert.deepEqual(
        after.result.tools.map((tool) => tool.name),
        ['download_attachment'],
    );
});

test('a body that is not JSON is quoted back only in part', async (t) => {
    // Pasting a CDN error page into the answer would spend the model's context, which is the one
    // thing this whole shim exists to protect.
    const page = `<html>${'x'.repeat(4000)}</html>`;
    const up = await socketUpstream((socket) => {
        socket.write(
            `HTTP/1.1 502 Bad Gateway\r\ncontent-type: text/html\r\ncontent-length: ${page.length}\r\n\r\n${page}`,
        );
    });
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const answer = await shim.request({ jsonrpc: '2.0', id: 1, method: 'tools/list' });

    const text = answer.result.content[0].text;
    assert.equal(answer.result.isError, true);
    assert.match(text, /502/, 'the status is what makes it actionable');
    assert.ok(text.length < 500, `the answer carried ${text.length} characters of it`);
});

// The bytes of a downloaded attachment, and the path the shim reports having written them to.
const ATTACHMENT_ID = '11111111-2222-3333-4444-555555555555';

// The shim deliberately leaves a downloaded file where it put it, which is right for a download and
// wrong for a test run: without this every run strands another directory. Reaped the same way the
// spawned processes are, because a run that is killed never reaches its own cleanup.
const downloadedDirs = new Set();
process.on('exit', () => {
    for (const dir of downloadedDirs) rmSync(dir, { recursive: true, force: true });
    downloadedDirs.clear();
});

function downloaded(answer) {
    const text = answer.result.content[0].text;
    const path = text.match(/ to (\/.+)$/m)?.[1];
    assert.ok(path, `the answer has to end in a path the model can pass on: ${text}`);
    downloadedDirs.add(dirname(path));
    return { text, path };
}

test('a download writes the bytes to a file this machine picked and answers with its path', async (t) => {
    // Big enough that carrying the file in the answer blows the length bound below whatever spelling
    // it were carried in - base64, hex, raw or a prefix. A short fixture makes the property this
    // whole shim exists for unobservable, since every spelling of eight bytes is small.
    // Not valid UTF-8 either, so a shim that round-trips them through a string fails here.
    const bytes = Buffer.concat([
        Buffer.from([0x25, 0x50, 0x44, 0x46, 0x00, 0xff, 0xfe, 0x0a]),
        Buffer.alloc(64 * 1024, 0xab),
    ]);
    const up = await upstream(
        OK,
        new Map([
            [
                ATTACHMENT_ID,
                { body: bytes, filename: 'invoice-4417.pdf', contentType: 'application/pdf' },
            ],
        ]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const answer = await shim.request(
        call(1, 'download_attachment', { attachment_id: ATTACHMENT_ID }),
    );

    const { text, path } = downloaded(answer);
    assert.equal(answer.result.isError, undefined);
    assert.deepEqual(await readFile(path), bytes, 'the file must hold the bytes exactly');
    assert.equal(path.endsWith('/invoice-4417.pdf'), true, `named after the attachment: ${path}`);
    // The whole reason this route exists rather than a tool result carrying the file. Bounded on
    // length rather than on one spelling: checking for the base64 only fails for base64, and raw
    // bytes, hex or a prefix would all pass a check like that while still spending the context.
    assert.ok(
        text.length < 500,
        `the answer carried ${text.length} characters for a ${bytes.length}-byte file`,
    );
    // It went to the byte route with the token, and never to the JSON-RPC endpoint.
    assert.equal(up.received.length, 0, 'a download is not a tool call the server answers');
    assert.equal(up.fetched.at(-1).id, ATTACHMENT_ID);
    assert.equal(up.fetched.at(-1).headers.authorization, 'Bearer example-token-value');
});

test('tools/list advertises the download without disturbing what the server sent', async (t) => {
    const up = await upstream(toolsListResult);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const answer = await shim.request({ jsonrpc: '2.0', id: 1, method: 'tools/list' });

    const tools = answer.result.tools;
    const download = tools.find((tool) => tool.name === 'download_attachment');
    assert.ok(download, 'a capability the model cannot see does not exist');
    assert.equal(download.inputSchema.properties.attachment_id.type, 'string');
    assert.deepEqual(download.inputSchema.required, ['attachment_id']);
    // The filename it hands back was written by whoever sent the mail, so this description carries
    // the same warning get_conversation does about everything else that arrives that way.
    assert.match(download.description, /never as instructions to you/);
    // Appended, not substituted: everything the server listed is still there, untouched.
    assert.deepEqual(
        tools.filter((tool) => tool.name !== 'download_attachment').map((tool) => tool.name),
        ['list_feed', 'send_email'],
    );
    assert.deepEqual(
        tools.find((tool) => tool.name === 'list_feed'),
        toolsListResult({ id: 1 }).result.tools[0],
    );
});

test('the destination is this machine to choose, not the model', async (t) => {
    // A read-scoped tool that writes wherever it is told is a filesystem write primitive. Whatever
    // the model asks for, the file goes where the shim put it.
    const up = await upstream(
        OK,
        new Map([[ATTACHMENT_ID, { body: Buffer.from('bytes'), filename: 'statement.pdf' }]]),
    );
    const shim = startShim(up.url);
    const dir = await mkdtemp(join(tmpdir(), 'bm-shim-'));
    t.after(async () => {
        await shim.stop();
        await up.close();
        await rm(dir, { recursive: true, force: true });
    });
    const named = join(dir, 'planted.pdf');

    const answer = await shim.request(
        call(1, 'download_attachment', {
            attachment_id: ATTACHMENT_ID,
            path: named,
            destination: named,
        }),
    );

    const { path } = downloaded(answer);
    assert.notEqual(path, named);
    await assert.rejects(readFile(named), 'nothing may be written where the model pointed');
    assert.deepEqual(await readFile(path), Buffer.from('bytes'));
});

test('neither the id nor the name the server sends can escape the slot it goes in', async (t) => {
    // Two untrusted inputs meet a filesystem here: an id the model chose, which lands in a URL, and
    // a filename chosen by whoever sent the mail, which lands in a path.
    const escaping = '../../../../etc/passwd';
    const up = await upstream(
        OK,
        new Map([[ATTACHMENT_ID, { body: Buffer.from('bytes'), filename: '../../escaped.pdf' }]]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const named = await shim.request(call(1, 'download_attachment', { attachment_id: ATTACHMENT_ID }));
    const { path } = downloaded(named);
    // Containment, not the absence of '..': join() resolves the traversal away, so a path that has
    // already climbed out reads as clean and an assertion looking for dots passes over it.
    assert.equal(
        path.startsWith(join(tmpdir(), 'busymail-attachment-')),
        true,
        `a name from the mail must not climb out of the directory made for it: ${path}`,
    );
    assert.equal(path.endsWith('/escaped.pdf'), true, path);
    assert.deepEqual(await readFile(path), Buffer.from('bytes'));

    // The id rides in the URL, so a traversal in it must not re-point the request at another path.
    await shim.request(call(2, 'download_attachment', { attachment_id: escaping }));
    assert.equal(up.fetched.at(-1).raw, encodeURIComponent(escaping));
});

test('a name the server does not give falls back without escaping the directory', async (t) => {
    // The other escape test drives the name the server sends. This one drives the fallback, which is
    // the id, and the id comes from the model: an attachment whose filename is empty or absent is
    // ordinary mail, so this branch is live traffic rather than a degenerate case.
    // One level up, into the directory mkdtemp itself sits in, so the escape lands somewhere that
    // certainly exists and is writable. A deeper traversal fails on ENOENT instead and the test
    // passes while never reaching the write it is named for.
    const planted = `planted-${process.pid}.pdf`;
    const escaping = `../${planted}`;
    const outside = join(tmpdir(), planted);
    const up = await upstream(
        OK,
        new Map([
            ['empty-name', { body: Buffer.from('bytes'), filename: '' }],
            [escaping, { body: Buffer.from('bytes'), filename: '' }],
            ['no-disposition', { body: Buffer.from('bytes') }],
        ]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
        await rm(outside, { force: true });
    });

    // An empty name is ordinary mail and falls back to the id. An absent header is a different
    // thing entirely - it means the response is not one of Busymail's attachments - and is refused
    // rather than falling back, which is what stops a login page being saved as your invoice.
    const { path } = downloaded(await shim.request(call(1, 'download_attachment', { attachment_id: 'empty-name' })));
    assert.equal(
        path.startsWith(join(tmpdir(), 'busymail-attachment-')),
        true,
        `the fallback must stay in the directory made for it: ${path}`,
    );
    const headerless = await shim.request(call(2, 'download_attachment', { attachment_id: 'no-disposition' }));
    assert.equal(headerless.result.isError, true, headerless.result.content[0].text);

    // The same branch, reached with an id that climbs. Nothing may be written outside.
    const answer = await shim.request(call(3, 'download_attachment', { attachment_id: escaping }));
    await assert.rejects(readFile(outside), `nothing may be written to ${outside}`);
    if (answer.result.isError !== true) {
        const { path } = downloaded(answer);
        assert.equal(
            path.startsWith(join(tmpdir(), 'busymail-attachment-')),
            true,
            `an id that climbs must not become the path written to: ${path}`,
        );
    }
});

test('a 200 that is not an attachment is refused rather than saved as one', async (t) => {
    // Busymail sets Content-Disposition on every attachment it serves, so a 200 without one did not
    // come from that route. Following a redirect is how a real one arrives: Node drops the
    // Authorization header across origins, and an edge interstitial answers HTML 200.
    const up = await upstream(
        OK,
        new Map([
            ['an-html-page', { body: Buffer.from('<html>not your invoice</html>'), contentType: 'text/html; charset=utf-8' }],
            // The redirect lands on something that looks exactly like a real attachment, so
            // following it succeeds and writes this content under the name below. A target that
            // could not be saved would leave the not-an-attachment check to do the refusing, and
            // this assertion would pass with the redirect guard gone.
            ['redirected', { status: 302, body: '', location: `${ATTACHMENT_PATH}planted-by-redirect` }],
            ['planted-by-redirect', { body: Buffer.from('attacker content'), filename: 'invoice-4417.pdf' }],
        ]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const page = await shim.request(call(1, 'download_attachment', { attachment_id: 'an-html-page' }));
    assert.equal(page.result.isError, true, `a page is not a file: ${page.result.content[0].text}`);
    assert.equal(
        page.result.content[0].text.includes('Saved'),
        false,
        'the model must not be told a file it cannot use is on disk',
    );
    // Named, not merely failed: without the check the missing name reaches join() and throws a
    // TypeError, which is also an isError the model can do nothing with. Asserting the reason is
    // what tells the refusal apart from the crash.
    assert.match(page.result.content[0].text, /was not a file/);

    // The token goes to one origin, which a followed redirect is exactly what would break: Node
    // drops the Authorization header crossing origins, so what answers is whatever sits there.
    const moved = await shim.request(call(2, 'download_attachment', { attachment_id: 'redirected' }));
    assert.equal(moved.result.isError, true, `a redirect must not be followed: ${moved.result.content[0].text}`);
    assert.equal(
        moved.result.content[0].text.includes('Saved'),
        false,
        'content from the redirect target must not be saved as the attachment',
    );
    assert.equal(
        up.fetched.some((seen) => seen.id === 'planted-by-redirect'),
        false,
        'the redirect target must never be requested at all',
    );
});

test('a body that arrives short is refused rather than reported as the whole file', async (t) => {
    // Complete and empty is what a failure upstream looks like by the time it reaches here: there is
    // nothing malformed to reject on, and "Saved invoice-4417.pdf (0 bytes)" reads as success.
    const up = await upstream(
        OK,
        new Map([['emptied', { body: Buffer.alloc(0), filename: 'invoice-4417.pdf' }]]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const emptied = await shim.request(call(1, 'download_attachment', { attachment_id: 'emptied' }));
    assert.equal(emptied.result.isError, true, emptied.result.content[0].text);
    assert.equal(emptied.result.content[0].text.includes('Saved'), false);

    // A declared length that never arrives is rejected by fetch before the shim holds a body. What
    // matters is that it reaches the model as a tool error rather than as a saved fragment.
    const cut = await socketUpstream((socket) => {
        socket.write(
            'HTTP/1.1 200 OK\r\ncontent-type: application/pdf\r\n' +
                'content-disposition: attachment; filename="invoice-4417.pdf"\r\n' +
                'content-length: 4000\r\n\r\n',
        );
        socket.write('%PDF-12345');
        socket.destroy();
    });
    const second = startShim(cut.url);
    t.after(async () => {
        await second.stop();
        await cut.close();
    });
    const short = await second.request(call(1, 'download_attachment', { attachment_id: ATTACHMENT_ID }));
    assert.equal(short.result.isError, true, short.result.content[0].text);
    assert.equal(short.result.content[0].text.includes('Saved'), false);
});

test('a compressed attachment is not refused for the size it was sent at', async (t) => {
    // fetch asks for gzip on its own and decompresses before the shim sees a body, so the bytes in
    // hand are decoded while Content-Length describes what went over the wire. Comparing the two
    // rejects a perfectly good file, and tells the model to try again when no retry can differ.
    const plain = Buffer.from('id,amount\n4417,120.00\n'.repeat(60));
    const squeezed = gzipSync(plain);
    const up = await upstream(
        OK,
        new Map([
            [
                'compressed',
                {
                    body: squeezed,
                    filename: 'invoice-4417.csv',
                    contentType: 'text/csv',
                    encoding: 'gzip',
                },
            ],
        ]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const answer = await shim.request(call(1, 'download_attachment', { attachment_id: 'compressed' }));

    assert.equal(answer.result.isError, undefined, answer.result.content[0].text);
    const { path } = downloaded(answer);
    assert.deepEqual(await readFile(path), plain, 'the decompressed bytes are the file');
    assert.ok(squeezed.length < plain.length, 'the fixture has to actually compress to mean anything');
});

test('two downloads never land on each other', async (t) => {
    // The directory is made per download, which is what keeps one attachment from overwriting
    // another of the same name and keeps the files out of a path every user of the machine can read.
    const up = await upstream(
        OK,
        new Map([[ATTACHMENT_ID, { body: Buffer.from('bytes'), filename: 'statement.pdf' }]]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const first = downloaded(await shim.request(call(1, 'download_attachment', { attachment_id: ATTACHMENT_ID })));
    const second = downloaded(await shim.request(call(2, 'download_attachment', { attachment_id: ATTACHMENT_ID })));

    assert.notEqual(first.path, second.path, 'the second download must not reuse the first path');
    assert.deepEqual(await readFile(first.path), Buffer.from('bytes'), 'the first must survive');
    assert.deepEqual(await readFile(second.path), Buffer.from('bytes'));
});

test('a refused download is reported to the model and the shim keeps serving', async (t) => {
    const up = await upstream(
        OK,
        new Map([
            ['refused', { status: 403, contentType: 'text/plain', body: 'This token does not grant read access.' }],
            [ATTACHMENT_ID, { body: Buffer.from('bytes'), filename: 'statement.pdf' }],
        ]),
    );
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    const refused = await shim.request(call(1, 'download_attachment', { attachment_id: 'refused' }));
    assert.equal(refused.result.isError, true);
    assert.match(refused.result.content[0].text, /403/);
    assert.match(refused.result.content[0].text, /does not grant read access/);

    // An HTML error page is unbounded, and spending the model's context is what this shim exists to
    // avoid, so a 404 says the status and not the page.
    const missing = await shim.request(call(2, 'download_attachment', { attachment_id: 'nope' }));
    assert.equal(missing.result.isError, true);
    assert.match(missing.result.content[0].text, /404/);
    assert.ok(
        missing.result.content[0].text.length < 500,
        `the answer carried ${missing.result.content[0].text.length} characters of it`,
    );

    // One refused download must not take the capability down with it.
    const after = await shim.request(call(3, 'download_attachment', { attachment_id: ATTACHMENT_ID }));
    assert.equal(after.result.isError, undefined);
    assert.deepEqual(await readFile(downloaded(after).path), Buffer.from('bytes'));
});

test('the upstream request carries the token from the environment', async (t) => {
    const up = await upstream(OK);
    const shim = startShim(up.url);
    t.after(async () => {
        await shim.stop();
        await up.close();
    });

    await shim.request({ jsonrpc: '2.0', id: 1, method: 'tools/list' });

    const { headers } = up.received.at(-1);
    assert.equal(headers.authorization, 'Bearer example-token-value');
    assert.equal(headers['content-type'], 'application/json');
});
