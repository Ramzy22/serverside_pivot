{
  const $ = (s, r = document) => r.querySelector(s);
  const $$ = (s, r = document) => [...r.querySelectorAll(s)];

  // Only an explicit answer leaves the site. No automatic pageview or user ID.
  const campaign = new URLSearchParams(location.search).get('utm_campaign');
  const source = /^SSP-0(?:0[1-9]|1\d|2[0-4])$/.test(campaign) ? campaign : 'direct';
  if (source !== 'direct') {
    for (const link of $$('a[href]')) {
      const url = new URL(link.href);
      if (url.origin === location.origin && /^\/(?:chat-app|(?:chatgpt|claude|mcp)-pivot-table)\/$/.test(url.pathname)) {
        url.searchParams.set('utm_campaign', source);
        link.href = url.href;
      }
    }
  }
  for (const group of $$('[data-pivot-feedback]')) {
    const buttons = $$('[data-result]', group);
    const status = $('[role=status]', group);
    for (const button of buttons) button.addEventListener('click', async () => {
      buttons.forEach(b => b.disabled = true);
      status.textContent = 'Sending…';
      try {
        const reply = await fetch('https://ssp-guide-feedback.serversidepivot.workers.dev/vote', {
          method: 'POST', credentials: 'omit', referrerPolicy: 'no-referrer',
          body: [group.dataset.pivotFeedback, source, button.dataset.result].join('|')
        });
        if (!reply.ok) throw new Error();
        status.textContent = 'Thanks for testing the pivot.';
      } catch {
        status.textContent = 'Could not send feedback. Try again later.';
        buttons.forEach(b => b.disabled = false);
      }
    });
  }
  const esc = s => String(s).replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));

  // Keep links to sections of the former single-page site working.
  if ($('.home')) {
    const pages = new Map(Object.entries({
      databases: 'databases/', browser: 'run-anywhere/', performance: 'benchmarks/#results',
      examples: 'examples/', products: 'docs/#start', more: 'docs/#start', quickstart: 'docs/#start',
      live: 'live-analytics/', users: 'enterprise/', production: 'enterprise/', aggrid: 'ag-grid/', faq: 'docs/#faq'
    }));
    const followSection = () => {
      const target = pages.get(location.hash.slice(1));
      if (target) location.replace(target);
    };
    followSection();
    window.addEventListener('hashchange', followSection);
  }

  // The red waves beside the headline, and their reflection beside the preview, sway. Their background shows the same lines, still, until this runs or when motion is reduced.
  const waves = $$('.wave');
  if (waves.length) fetch('assets/signal.svg').then(r => r.text()).then(text => {
    const svg = new DOMParser().parseFromString(text, 'image/svg+xml');
    const [, , width, height] = svg.documentElement.getAttribute('viewBox').split(' ').map(Number);
    const thickness = $('g', svg).getAttribute('stroke-width');
    const fade = $('linearGradient', svg);
    const red = waves[0].getContext('2d').createLinearGradient(fade.getAttribute('x1'), 0, fade.getAttribute('x2'), 0);
    for (const s of $$('stop', fade)) {
      const [r, g, b] = s.getAttribute('stop-color').match(/\w\w/g).map(v => parseInt(v, 16));
      red.addColorStop(s.getAttribute('offset') || 0, `rgb(${r} ${g} ${b} / ${s.getAttribute('stop-opacity')})`);
    }
    // Each line is "M x y C x y x y x y S x y x y": six points, at the same x in every line.
    const lines = $$('path', svg).map(p => p.getAttribute('d').match(/-?[\d.]+/g).map(Number));
    const xs = lines[0].filter((_, i) => i % 2 === 0);
    const middles = xs.map((_, k) => lines.reduce((sum, l) => sum + l[2 * k + 1], 0) / lines.length);
    const draw = (canvas, seconds, side) => {
      const pen = canvas.getContext('2d');
      pen.setTransform(canvas.width / width, 0, 0, canvas.height / height, 0, 0);
      pen.clearRect(0, 0, width, height);
      pen.strokeStyle = red;
      pen.lineWidth = thickness;
      // Two slow swings of different length, so the movement never visibly repeats. It starts from the still
      // drawing, travels inwards and dies out at the end of the lines, behind the preview.
      const sway = xs.map(x => {
        const reach = Math.min(seconds / 3, 1) * (1 - x / xs[5]);
        return [22 * reach * Math.sin(seconds * .8 - x / 130 + side), 1 + .3 * reach * Math.sin(seconds * .55 - x / 210 + side)];
      });
      for (const line of lines) {
        const y = sway.map(([lift, twist], k) => middles[k] + lift + (line[2 * k + 1] - middles[k]) * twist);
        pen.beginPath();
        pen.moveTo(xs[0], y[0]);
        pen.bezierCurveTo(xs[1], y[1], xs[2], y[2], xs[3], y[3]);
        pen.bezierCurveTo(2 * xs[3] - xs[2], 2 * y[3] - y[2], xs[4], y[4], xs[5], y[5]);
        pen.stroke();
      }
    };

    const still = matchMedia('(prefers-reduced-motion: reduce)');
    const seen = new Set();
    let seconds = 0, last = 0, frame = 0;
    // Left and right are out of step. A reflection moves with the wave above it.
    const paint = some => waves.forEach((canvas, i) => { if (some.has(canvas)) draw(canvas, seconds, i % 2); });
    const tick = now => {
      seconds += Math.min(now - last, 50) / 1000;
      last = now;
      paint(seen);
      frame = requestAnimationFrame(tick);
    };
    const update = () => {
      cancelAnimationFrame(frame);
      for (const w of waves) w.classList.toggle('moving', !still.matches);
      if (still.matches) for (const w of waves) w.width = w.width;
      else if (seen.size) { last = performance.now(); frame = requestAnimationFrame(tick); }
    };
    const resized = new ResizeObserver(() => {
      for (const w of waves) {
        w.width = Math.round(w.clientWidth * devicePixelRatio);
        w.height = Math.round(w.clientHeight * devicePixelRatio);
      }
      if (!still.matches) paint(new Set(waves));
    });
    const shown = new IntersectionObserver(entries => {
      for (const e of entries) seen[e.isIntersecting ? 'add' : 'delete'](e.target);
      update();
    });
    for (const w of waves) { resized.observe(w); shown.observe(w); }
    still.addEventListener('change', update);
    update();
  });

  const menus = $$('.top details');
  // Support & Enterprise: the label is a link, and the mouse opens the menu beside it. Touch and keyboard use the arrow.
  for (const split of $$('.split')) {
    const menu = $('details', split);
    let hovered = false;
    split.addEventListener('pointerenter', (e) => {
      if (e.pointerType === 'mouse') menu.open = hovered = true;
    });
    split.addEventListener('pointerleave', (e) => {
      if (e.pointerType === 'mouse') menu.open = hovered = false;
    });
    $('summary', menu).addEventListener('click', (e) => {
      if (hovered) e.preventDefault();
    });
  }
  document.addEventListener('click', e => {
    for (const menu of menus) {
      if (!menu.contains(e.target) || e.target.closest('a')) menu.open = false;
    }
  });
  document.addEventListener('keydown', e => {
    if (e.key !== 'Escape') return;
    for (const menu of menus) {
      if (menu.open) {
        menu.open = false;
        $('summary', menu).focus();
      }
    }
  });

  const video = $('.shot video');
  if (video) {
    const play = $('#play'), expand = $('#expand');
    video.controls = false;
    $('.media-tools').hidden = false;
    const start = () => video.play().catch(error => {
      if (error.name !== 'AbortError') video.controls = true;
    });
    const sync = () => { play.textContent = video.paused ? 'Play' : 'Pause'; };
    // Some browsers pick the first format and then fail to decode it, so try the other one.
    video.addEventListener('error', () => {
      const other = $$('source', video).find(s => s.src !== video.currentSrc && !s.dataset.tried);
      if (!other) return;
      other.dataset.tried = 'yes';
      video.src = other.src;
      start();
    });
    video.addEventListener('play', sync);
    video.addEventListener('pause', sync);
    play.addEventListener('click', () => video.paused ? start() : video.pause());
    expand.hidden = !(document.fullscreenEnabled || video.webkitEnterFullscreen);
    expand.addEventListener('click', async () => {
      try {
        if (document.fullscreenEnabled) await video.requestFullscreen();
        else video.webkitEnterFullscreen();
      } catch { video.controls = true; }
    });
    document.addEventListener('fullscreenchange', () => {
      video.controls = document.fullscreenElement === video;
    });
    // The recording plays and loops from the start. Its Pause button stops it.
    let resume = true;
    start();
    const preview = $('.preview-tabs');
    // The whole page takes the light theme while the light view is shown.
    const setLight = light => {
      const root = document.documentElement;
      if (light === root.classList.contains('light-view')) return;
      const change = () => {
        root.classList.toggle('light-view', light);
        $('meta[name=theme-color]').content = light ? '#ffffff' : '#0e0e0e';
      };
      if (document.startViewTransition && !matchMedia('(prefers-reduced-motion: reduce)').matches) document.startViewTransition(change);
      else change();
    };
    const caption = $('.sample-caption');
    const tradingCaption = caption.textContent;
    const launch = $('.launch');
    const tradingUrl = launch.getAttribute('href');
    preview.hidden = false;
    preview.addEventListener('selection', ({detail: index}) => {
      const panel = document.getElementById('p-preview-' + index);
      const sample = $('.sample', panel);
      const label = document.getElementById(panel.getAttribute('aria-labelledby')).textContent;
      launch.setAttribute('aria-label', 'Open the ' + label + ' view in the live demo');
      if (sample) {
        if (!video.paused) resume = true;
        else if ($('.media-tools').hidden === false) resume = false;
        video.pause();
        launch.href = sample.href;
        caption.textContent = $('img', sample).alt;
      } else {
        launch.href = tradingUrl;
        caption.textContent = tradingCaption;
        if (resume && video.paused) start();
      }
      $('.media-tools').hidden = Boolean(sample);
      setLight(Boolean(sample?.hasAttribute('data-light')));
    });
  }

  const makeTabs = list => {
    const tabs = $$('[role=tab]', list);
    const select = tab => {
      if (tab.getAttribute('aria-selected') === 'true') return;
      for (const t of tabs) {
        const on = t === tab;
        t.setAttribute('aria-selected', on);
        t.tabIndex = on ? 0 : -1;
        const panel = document.getElementById(t.getAttribute('aria-controls'));
        panel.hidden = !on;
        const img = on && panel.querySelector('img[data-src]');
        if (img) { img.src = img.dataset.src; img.removeAttribute('data-src'); }
      }
      list.dispatchEvent(new CustomEvent('selection', {detail: tabs.indexOf(tab)}));
    };
    tabs.forEach((t, i) => {
      t.addEventListener('click', () => select(t));
      t.addEventListener('keydown', e => {
        const step = {ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1}[e.key];
        if (!step) return;
        e.preventDefault();
        const next = tabs[(i + step + tabs.length) % tabs.length];
        select(next);
        next.focus();
      });
    });
  };
  for (const list of $$('[role=tablist]')) makeTabs(list);

  if ($('#db-tabs')) {
    const showConnection = () => {
      const tab = document.getElementById(location.hash.slice(1))?.closest('#db-tabs button');
      if (tab) {
        tab.click();
        tab.scrollIntoView({block: 'start', inline: 'nearest'});
      }
    };
    showConnection();
    window.addEventListener('hashchange', showConnection);
  }

  for (const b of $$('.seg button')) b.addEventListener('click', () => {
    for (const o of $$('.seg button')) o.setAttribute('aria-pressed', o === b);
    $('#install-cmd').textContent = b.dataset.cmd;
    $('#install-copy').dataset.text = b.dataset.cmd;
  });

  document.addEventListener('click', e => {
    const run = e.target.closest('[data-run]');
    if (run) document.getElementById(run.dataset.run).showModal();
    // A click on the close button, or outside the window, closes it. So does Escape.
    else if (e.target.closest('.run-close') || e.target.matches('dialog.run-window')) e.target.closest('dialog').close();
  });

  document.addEventListener('click', async e => {
    const b = e.target.closest('.copy');
    if (!b) return;
    const box = b.closest('.code, .cmd, .install');
    const text = b.dataset.text ?? box.querySelector('code').innerText;
    try {
      await navigator.clipboard.writeText(text);
      b.textContent = 'Copied';
    } catch {
      const range = document.createRange();
      range.selectNodeContents(box.querySelector('code'));
      const sel = getSelection();
      sel.removeAllRanges();
      sel.addRange(range);
      b.textContent = 'Selected';
    }
    setTimeout(() => { b.textContent = 'Copy'; }, 1600);
  });

  // The live pivots load when they come near the screen. On phones and with data saving on, a button starts them.
  const pivots = $$('[data-playground]');
  if (pivots.length) {
    let loading = false;
    const load = () => {
      if (loading) return;
      loading = true;
      for (const p of pivots) p.classList.add('pg-loading');
      import(new URL(document.body.dataset.root + 'playground/playground.js', location.href)).catch(() => {
        for (const p of pivots) { p.classList.remove('pg-loading'); p.classList.add('pg-idle'); }
        loading = false;
      });
    };
    const ask = matchMedia('(max-width: 760px)').matches || navigator.connection?.saveData;
    for (const p of pivots) $('.pg-start', p)?.addEventListener('click', load);
    if (ask && pivots.every(p => $('.pg-start', p))) {
      for (const p of pivots) p.classList.add('pg-idle');
    } else {
      const near = new IntersectionObserver(seen => {
        if (seen.some(e => e.isIntersecting)) { near.disconnect(); load(); }
      }, {rootMargin: '300px'});
      for (const p of pivots) near.observe(p);
    }
  }

  const benchData = $('#bench-data');
  if (benchData) {
  const bench = JSON.parse(benchData.textContent);
  const state = {tier: '10M', wl: 'wide'};
  const ms = x => x.toLocaleString('en-US', {minimumFractionDigits: 1, maximumFractionDigits: 1}) + ' ms';
  const speed = r => {
    if (state.tier === '10M') return r.s10;
    const v = r[state.tier][0] / r[state.tier][1];
    return (v < 1.1 ? v.toFixed(2) : v.toFixed(1)) + '×';
  };
  const draw = () => {
    const rows = bench[state.wl].rows;
    const max = Math.max(...rows.map(r => r[state.tier][0]));
    $('#bench-rows').innerHTML = rows.map(r => {
      const [ag, sp] = r[state.tier];
      return `<div class="br"><div class="bn">${esc(r.n)}</div><div>` +
        `<div class="track ag"><i style="--w:${(ag / max).toFixed(4)}"></i>${ms(ag)}</div>` +
        `<div class="track sp"><i style="--w:${(sp / max).toFixed(4)}"></i>${ms(sp)}</div></div>` +
        `<div class="bx">${esc(speed(r))}</div></div>`;
    }).join('');
    const best = rows.map(speed).sort((a, b) => parseFloat(b) - parseFloat(a))[0];
    $('#bench-max').textContent = best;
    $('#bench-sum').textContent = `peak speedup across ${rows.length} interactive tests at ${state.tier} rows`;
    $('#bench-desc').textContent = `${state.wl === 'wide' ? 'Wide' : 'Hierarchy'} workload: ${bench[state.wl].desc}.`;
  };
  for (const b of $$('.ctrl button')) b.addEventListener('click', () => {
    const key = b.dataset.tier ? 'tier' : 'wl';
    state[key] = b.dataset.tier || b.dataset.wl;
    for (const o of $$(`.ctrl button[data-${key === 'tier' ? 'tier' : 'wl'}]`)) o.setAttribute('aria-pressed', o === b);
    draw();
  });
  draw();
  }

  const steps = $$('#states li');
  if (steps.length) {
  const still = matchMedia('(prefers-reduced-motion: reduce)');
  let at = 0;
  const tick = () => {
    if (still.matches) { steps.forEach(s => s.classList.add('on')); return; }
    steps.forEach((s, i) => s.classList.toggle('on', i <= at));
    at = at >= steps.length + 2 ? 0 : at + 1;
  };
  tick();
  setInterval(tick, 900);
  }
}
