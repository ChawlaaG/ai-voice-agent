require('dotenv').config();
const express = require('express');
const http    = require('http');
const https   = require('https');
const WebSocket = require('ws');
const Anthropic   = require('@anthropic-ai/sdk');

const PORT           = process.env.PORT || 3000;
const ANTHROPIC_KEY  = (process.env.ANTHROPIC_API_KEY  || '').trim();
const DEEPGRAM_KEY   = (process.env.DEEPGRAM_API_KEY   || '').trim();
const ELEVENLABS_KEY = (process.env.ELEVENLABS_API_KEY || '').trim();
const VOICE_ID       = 'Xb7hH8MSUJpSbSDYk0k2'; // Alice (British Accent)

// Fixed public URL — no tunnel needed
const PUBLIC_URL = 'https://178-104-94-224.sslip.io';

const anthropic = new Anthropic({ apiKey: ANTHROPIC_KEY });
const app    = express();
app.use(express.urlencoded({ extended: true }));
const server = http.createServer(app);
const wss    = new WebSocket.Server({ server });

app.post('/incoming-call', (req, res) => {
    console.log('\n📞 Incoming call!');
    const wssUrl = PUBLIC_URL.replace('https', 'wss') + '/stream';
    console.log('   Streaming to:', wssUrl);
    res.type('text/xml');
    res.send(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect><Stream url="${wssUrl}"/></Connect>
</Response>`);
});

wss.on('connection', (ws) => {
    console.log('\n🔌 Twilio WebSocket connected.');
    let streamSid = '';
    let history   = [];
    let busy      = false;
    let pending   = '';
    let timer     = null;

    const dgUrl = 'wss://api.deepgram.com/v1/listen' +
        '?encoding=mulaw&sample_rate=8000&model=nova-2' +
        '&smart_format=true&interim_results=true&endpointing=300&utterance_end_ms=1000&vad_events=true';

    console.log('🔵 Connecting to Deepgram...');
    const dg = new WebSocket(dgUrl, { headers: { Authorization: `Token ${DEEPGRAM_KEY}` } });

    dg.on('open',  () => console.log('🟢 Deepgram connected.'));
    dg.on('error', (e) => console.error('❌ Deepgram error:', e.message));
    dg.on('close', (c) => console.log('🔴 Deepgram closed, code:', c));

    dg.on('message', async (raw) => {
        const data = JSON.parse(raw);
        if (data.type === 'UtteranceEnd') {
            console.log('🔔 UtteranceEnd');
            if (pending && !busy) { clearTimeout(timer); await respond(pending); pending = ''; }
            return;
        }
        const text        = data?.channel?.alternatives?.[0]?.transcript || '';
        const isFinal     = data?.is_final;
        const speechFinal = data?.speech_final;
        if (isFinal && text) console.log(`📝 [DG] "${text}" | speech_final=${speechFinal}`);
        if (!text || !isFinal) return;
        pending = text;
        if (speechFinal) {
            clearTimeout(timer);
            const t = pending; pending = '';
            await respond(t);
        } else {
            clearTimeout(timer);
            timer = setTimeout(async () => {
                if (pending && !busy) { const t = pending; pending = ''; await respond(t); }
            }, 800);
        }
    });

    async function respond(text) {
        if (busy) { console.log('⏳ Still processing, skipping:', text); return; }
        busy = true;
        console.log(`\n🗣️  Caller: "${text}"`);
        try {
            history.push({ role: 'user', content: text });
            console.log('🧠 Calling Claude...');
            const cr = await anthropic.messages.create({
                model: 'claude-3-5-haiku-latest',
                max_tokens: 180,
                system: 'You are Alice, the professional and warm host for The Ivy Kensington restaurant in London. Your goal is to help customers make reservations. Speak naturally with a polite British tone. Keep replies to 1-2 short sentences. If this is the start of the call, greet them warmly and ask how you can help with their reservation.',
                messages: history,
            });
            const reply = cr.content[0].text.trim();
            history.push({ role: 'assistant', content: reply });
            console.log(`🤖 Claude: "${reply}"`);
            console.log('🔊 Calling ElevenLabs...');
            await ttsStream(reply, ws, streamSid);
        } catch (e) {
            console.error('❌ Pipeline error:', e.message);
            try {
                console.log('🔊 Calling ElevenLabs for fallback error message...');
                await ttsStream("I'm sorry, I am having trouble connecting to my brain right now. Please check my API configuration.", ws, streamSid);
            } catch (err) {
                console.error('❌ Fallback TTS error:', err.message);
            }
        } finally {
            busy = false;
        }
    }

    ws.on('message', (msg) => {
        try {
            const m = JSON.parse(msg);
            if (m.event === 'start') { 
                streamSid = m.start.streamSid; 
                console.log('📡 Stream SID:', streamSid); 
                // Initial greeting from Alice
                setTimeout(() => { respond("Hello, welcome to The Ivy Kensington."); }, 500);
            }
            if (m.event === 'media') {
                const buf = Buffer.from(m.media.payload, 'base64');
                if (dg.readyState === WebSocket.OPEN) dg.send(buf);
            }
        } catch (e) { console.error('❌ WS parse error:', e.message); }
    });

    ws.on('close', () => { console.log('📵 Call ended.'); clearTimeout(timer); if (dg.readyState === WebSocket.OPEN) dg.close(); });
    ws.on('error', (e) => console.error('❌ WS error:', e.message));
});

function ttsStream(text, ws, streamSid) {
    return new Promise((resolve, reject) => {
        const body = JSON.stringify({ text, model_id: 'eleven_turbo_v2_5', voice_settings: { stability: 0.4, similarity_boost: 0.75 } });
        const req = https.request({
            hostname: 'api.elevenlabs.io',
            path: `/v1/text-to-speech/${VOICE_ID}/stream?output_format=ulaw_8000&optimize_streaming_latency=2`,
            method: 'POST',
            headers: { 'xi-api-key': ELEVENLABS_KEY, 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) }
        }, (res) => {
            console.log('   ElevenLabs HTTP status:', res.statusCode);
            if (res.statusCode !== 200) {
                const chunks = [];
                res.on('data', (c) => chunks.push(c));
                res.on('end', () => reject(new Error(`ElevenLabs ${res.statusCode}: ${Buffer.concat(chunks).toString()}`)));
                return;
            }
            res.on('data', (chunk) => {
                if (ws.readyState === WebSocket.OPEN && streamSid) {
                    for (let i = 0; i < chunk.length; i += 1600) {
                        ws.send(JSON.stringify({
                            event: 'media', streamSid,
                            media: { payload: chunk.slice(i, i + 1600).toString('base64') }
                        }));
                    }
                }
            });
            res.on('end', () => {
                if (ws.readyState === WebSocket.OPEN && streamSid) {
                    ws.send(JSON.stringify({ event: 'mark', streamSid, mark: { name: 'done' } }));
                    console.log('📤 Audio streamed to caller.');
                }
                resolve();
            });
        });
        req.on('error', reject);
        req.write(body);
        req.end();
    });
}

server.listen(PORT, () => {
    console.log(`\n🚀 AI Voice Agent running on port ${PORT}`);
    console.log(`   Deepgram  : ${DEEPGRAM_KEY   ? '✅' : '❌ MISSING'}`);
    console.log(`   Anthropic : ${ANTHROPIC_KEY  ? '✅' : '❌ MISSING'}`);
    console.log(`   ElevenLabs: ${ELEVENLABS_KEY && ELEVENLABS_KEY !== 'your_elevenlabs_api_key_here' ? '✅' : '❌ MISSING'}`);
    console.log(`\n🌐 Webhook URL: ${PUBLIC_URL}/incoming-call`);
});
