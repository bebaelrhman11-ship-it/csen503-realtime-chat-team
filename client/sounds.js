// Notification sounds, generated with the Web Audio API (no audio files).
// Browsers only allow sound after the user has tapped the page, so unlock()
// is called on the first tap/click; phones on silent mode may stay muted.

const Sounds = {
  ctx: null,
  enabled: true,

  unlock() {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) return;
    if (!this.ctx) this.ctx = new AudioCtx();
    if (this.ctx.state === "suspended") this.ctx.resume();
  },

  // One soft bell note: a sine wave plus a quieter overtone, fading out.
  bell(frequency, start, length, volume) {
    const ctx = this.ctx;
    const gain = ctx.createGain();
    gain.gain.setValueAtTime(0.0001, start);
    gain.gain.exponentialRampToValueAtTime(volume, start + 0.01);
    gain.gain.exponentialRampToValueAtTime(0.0001, start + length);
    gain.connect(ctx.destination);

    for (const [ratio, level] of [[1, 1], [2.01, 0.25]]) {
      const osc = ctx.createOscillator();
      const partial = ctx.createGain();
      osc.type = "sine";
      osc.frequency.value = frequency * ratio;
      partial.gain.value = level;
      osc.connect(partial).connect(gain);
      osc.start(start);
      osc.stop(start + length + 0.05);
    }
  },

  ready() {
    return this.enabled && this.ctx && this.ctx.state === "running";
  },

  // Bright rising three-note chime for an incoming message.
  incoming() {
    if (!this.ready()) return;
    const t = this.ctx.currentTime;
    this.bell(1046.5, t, 0.35, 0.18);        // C6
    this.bell(1318.5, t + 0.09, 0.4, 0.16);  // E6
    this.bell(1568.0, t + 0.18, 0.7, 0.16);  // G6
  },

  // Short soft "pop" when our own message is accepted by the server.
  sent() {
    if (!this.ready()) return;
    const t = this.ctx.currentTime;
    this.bell(784, t, 0.12, 0.06);
    this.bell(1175, t + 0.05, 0.15, 0.05);
  },
};
