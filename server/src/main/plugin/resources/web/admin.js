// Helix Data Services administration page (CWDI-501). Plain script, no build: it reads the plugin's admin REST API
// (/plugin/helix-data-services/api/v1/admin) and the driver details (/connection). Text is set with textContent only.
(function () {
  'use strict';
  var API = '../../../../plugin/helix-data-services/api/v1/';

  var TEXT = {
    en: { title: 'Data services', services: 'Services', queries: 'Running queries', history: 'History', settings: 'Settings',
      user: 'User', service: 'Service', outcome: 'Outcome', all: 'All', errors: 'Errors', hours: 'Hours', show: 'Show',
      off: 'The SQL endpoint is off: turn it on with flight.enabled=true in the settings file, then restart.',
      on: 'SQL endpoint on port {0}. {1}, {2} running, {3} waiting.',
      serviceCount: { one: '{0} service', other: '{0} services' },
      name: 'Service', owner: 'Owner', version: 'Version', pipeline: 'Pipeline', status: 'Status', actions: 'Actions',
      published: 'published', sharing: 'Sharing', unpublish: 'Unpublish', clearCache: 'Clear cache',
      allServices: 'all services', cache: 'Result cache', cacheOff: 'The result cache is off (cache.enabled=false).', cacheEmpty: 'Nothing is cached.', cachedScans: { one: '{0} cached scan', other: '{0} cached scans' }, confirmClear: 'Clear the result cache of {0}? The next queries read the pipelines again.', cacheLine: '{0}, {1} of {2}. Since the start: {3} answered from the cache, {4} read from the pipeline, {5} evicted, {6} too big to keep.', noServices: 'No services are published.', problems: 'Definitions not offered',
      confirmUnpublish: 'Unpublish {0}? Its definition file is deleted; the pipeline stays.',
      id: 'Query', started: 'Started', phase: 'Phase', rows: 'Rows read', sql: 'SQL (values hidden)', cancel: 'Cancel',
      noQueries: 'No queries are running.', confirmCancel: 'Cancel query {0} of {1}?',
      when: 'When', time: 'Time', sent: 'Rows sent', plan: 'Plan and push-down', noHistory: 'No queries match.',
      file: 'Settings file', restart: 'Change them in the file, then restart the server.', driver: 'JDBC driver',
      download: 'Download', failed: 'That did not work: {0}' },
    de: { title: 'Datendienste', services: 'Dienste', queries: 'Laufende Abfragen', history: 'Verlauf', settings: 'Einstellungen',
      user: 'Benutzer', service: 'Dienst', outcome: 'Ergebnis', all: 'Alle', errors: 'Fehler', hours: 'Stunden', show: 'Anzeigen',
      off: 'Der SQL-Endpunkt ist aus: in der Einstellungsdatei flight.enabled=true setzen und den Server neu starten.',
      on: 'SQL-Endpunkt auf Port {0}. {1}, {2} laufend, {3} wartend.',
      serviceCount: { one: '{0} Dienst', other: '{0} Dienste' },
      name: 'Dienst', owner: 'Eigentümer', version: 'Version', pipeline: 'Pipeline', status: 'Status', actions: 'Aktionen',
      published: 'veröffentlicht', sharing: 'Freigabe', unpublish: 'Veröffentlichung aufheben', clearCache: 'Cache leeren',
      allServices: 'allen Diensten', cache: 'Ergebnis-Cache', cacheOff: 'Der Ergebnis-Cache ist aus (cache.enabled=false).', cacheEmpty: 'Nichts im Cache.', cachedScans: { one: '{0} Scan im Cache', other: '{0} Scans im Cache' }, confirmClear: 'Ergebnis-Cache von {0} leeren? Die nächsten Abfragen lesen die Pipelines erneut.', cacheLine: '{0}, {1} von {2}. Seit dem Start: {3} aus dem Cache beantwortet, {4} aus der Pipeline gelesen, {5} verdrängt, {6} zu groß zum Behalten.', noServices: 'Es sind keine Dienste veröffentlicht.', problems: 'Nicht angebotene Definitionen',
      confirmUnpublish: '{0} nicht mehr veröffentlichen? Die Definitionsdatei wird gelöscht, die Pipeline bleibt.',
      id: 'Abfrage', started: 'Gestartet', phase: 'Phase', rows: 'Gelesene Zeilen', sql: 'SQL (Werte verborgen)', cancel: 'Abbrechen',
      noQueries: 'Es laufen keine Abfragen.', confirmCancel: 'Abfrage {0} von {1} abbrechen?',
      when: 'Wann', time: 'Dauer', sent: 'Gesendete Zeilen', plan: 'Plan und Push-down', noHistory: 'Keine passenden Abfragen.',
      file: 'Einstellungsdatei', restart: 'In der Datei ändern, dann den Server neu starten.', driver: 'JDBC-Treiber',
      download: 'Herunterladen', failed: 'Das hat nicht funktioniert: {0}' },
    es: { title: 'Servicios de datos', services: 'Servicios', queries: 'Consultas en curso', history: 'Historial', settings: 'Configuración',
      user: 'Usuario', service: 'Servicio', outcome: 'Resultado', all: 'Todos', errors: 'Errores', hours: 'Horas', show: 'Mostrar',
      off: 'El punto de acceso SQL está apagado: actívelo con flight.enabled=true en el archivo de configuración y reinicie.',
      on: 'Punto de acceso SQL en el puerto {0}. {1}, {2} en curso, {3} en espera.',
      serviceCount: { one: '{0} servicio', other: '{0} servicios' },
      name: 'Servicio', owner: 'Propietario', version: 'Versión', pipeline: 'Pipeline', status: 'Estado', actions: 'Acciones',
      published: 'publicado', sharing: 'Compartir', unpublish: 'Retirar', clearCache: 'Vaciar caché',
      allServices: 'todos los servicios', cache: 'Caché de resultados', cacheOff: 'La caché de resultados está desactivada (cache.enabled=false).', cacheEmpty: 'No hay nada en caché.', cachedScans: { one: '{0} lectura en caché', other: '{0} lecturas en caché' }, confirmClear: '¿Vaciar la caché de resultados de {0}? Las próximas consultas volverán a leer las pipelines.', cacheLine: '{0}, {1} de {2}. Desde el inicio: {3} respondidas desde la caché, {4} leídas de la pipeline, {5} desalojadas, {6} demasiado grandes para guardarlas.', noServices: 'No hay servicios publicados.', problems: 'Definiciones no ofrecidas',
      confirmUnpublish: '¿Retirar {0}? Se borra su archivo de definición; el pipeline se conserva.',
      id: 'Consulta', started: 'Inicio', phase: 'Fase', rows: 'Filas leídas', sql: 'SQL (valores ocultos)', cancel: 'Cancelar',
      noQueries: 'No hay consultas en curso.', confirmCancel: '¿Cancelar la consulta {0} de {1}?',
      when: 'Cuándo', time: 'Tiempo', sent: 'Filas enviadas', plan: 'Plan y push-down', noHistory: 'Ninguna consulta coincide.',
      file: 'Archivo de configuración', restart: 'Cámbielos en el archivo y reinicie el servidor.', driver: 'Controlador JDBC',
      download: 'Descargar', failed: 'No funcionó: {0}' },
    fr: { title: 'Services de données', services: 'Services', queries: 'Requêtes en cours', history: 'Historique', settings: 'Paramètres',
      user: 'Utilisateur', service: 'Service', outcome: 'Résultat', all: 'Tous', errors: 'Erreurs', hours: 'Heures', show: 'Afficher',
      off: 'Le point d’accès SQL est arrêté : activez-le avec flight.enabled=true dans le fichier de paramètres, puis redémarrez.',
      on: 'Point d’accès SQL sur le port {0}. {1}, {2} en cours, {3} en attente.',
      serviceCount: { one: '{0} service', other: '{0} services' },
      name: 'Service', owner: 'Propriétaire', version: 'Version', pipeline: 'Pipeline', status: 'État', actions: 'Actions',
      published: 'publié', sharing: 'Partage', unpublish: 'Dépublier', clearCache: 'Vider le cache',
      allServices: 'tous les services', cache: 'Cache de résultats', cacheOff: 'Le cache de résultats est désactivé (cache.enabled=false).', cacheEmpty: 'Rien n’est en cache.', cachedScans: { one: '{0} lecture en cache', other: '{0} lectures en cache' }, confirmClear: 'Vider le cache de résultats de {0} ? Les prochaines requêtes reliront les pipelines.', cacheLine: '{0}, {1} sur {2}. Depuis le démarrage : {3} servies par le cache, {4} lues dans la pipeline, {5} évincées, {6} trop grandes pour être gardées.', noServices: 'Aucun service n’est publié.', problems: 'Définitions non proposées',
      confirmUnpublish: 'Dépublier {0} ? Son fichier de définition est supprimé ; le pipeline reste.',
      id: 'Requête', started: 'Début', phase: 'Phase', rows: 'Lignes lues', sql: 'SQL (valeurs masquées)', cancel: 'Annuler',
      noQueries: 'Aucune requête en cours.', confirmCancel: 'Annuler la requête {0} de {1} ?',
      when: 'Quand', time: 'Durée', sent: 'Lignes envoyées', plan: 'Plan et push-down', noHistory: 'Aucune requête ne correspond.',
      file: 'Fichier de paramètres', restart: 'Modifiez-les dans le fichier, puis redémarrez le serveur.', driver: 'Pilote JDBC',
      download: 'Télécharger', failed: 'Cela n’a pas fonctionné : {0}' },
    zh: { title: '数据服务', services: '服务', queries: '正在运行的查询', history: '历史记录', settings: '设置',
      user: '用户', service: '服务', outcome: '结果', all: '全部', errors: '错误', hours: '小时', show: '显示',
      off: 'SQL 端点已关闭：请在设置文件中设置 flight.enabled=true，然后重新启动。',
      on: 'SQL 端点端口 {0}。{1}，{2} 个正在运行，{3} 个等待中。',
      serviceCount: { other: '{0} 个服务' },
      name: '服务', owner: '所有者', version: '版本', pipeline: '管道', status: '状态', actions: '操作',
      published: '已发布', sharing: '共享', unpublish: '取消发布', clearCache: '清除缓存',
      allServices: '所有服务', cache: '结果缓存', cacheOff: '结果缓存已关闭（cache.enabled=false）。', cacheEmpty: '缓存中没有内容。', cachedScans: { other: '缓存了 {0} 次读取' }, confirmClear: '清除 {0} 的结果缓存？之后的查询将重新读取管道。', cacheLine: '{0}，占用 {1}，上限 {2}。自启动以来：{3} 次由缓存回答，{4} 次从管道读取，{5} 次被淘汰，{6} 次过大未保留。', noServices: '没有已发布的服务。', problems: '未提供的定义',
      confirmUnpublish: '取消发布 {0}？其定义文件将被删除；管道保留。',
      id: '查询', started: '开始时间', phase: '阶段', rows: '已读取行数', sql: 'SQL（值已隐藏）', cancel: '取消',
      noQueries: '没有正在运行的查询。', confirmCancel: '取消 {1} 的查询 {0}？',
      when: '时间', time: '耗时', sent: '已发送行数', plan: '计划和下推', noHistory: '没有匹配的查询。',
      file: '设置文件', restart: '在文件中修改，然后重新启动服务器。', driver: 'JDBC 驱动程序',
      download: '下载', failed: '操作失败：{0}' }
  };

  function language() {
    var tag = '';
    try { tag = window.parent.document.documentElement.lang || ''; } catch (e) { /* another origin */ }
    tag = (tag || navigator.language || 'en').toLowerCase();
    var l = tag.split(/[-_]/)[0];
    return TEXT[l] ? l : 'en';
  }
  var L = language();
  document.documentElement.lang = L;
  function t(key) {
    var s = TEXT[L][key] || TEXT.en[key] || key;
    for (var i = 1; i < arguments.length; i++) s = s.split('{' + (i - 1) + '}').join(String(arguments[i]));
    return s;
  }

  /** A count with its noun in the page's language: "1 service", "2 services". */
  function count(key, n) {
    var forms = TEXT[L][key] || TEXT.en[key];
    var rule = 'other';
    try { rule = new Intl.PluralRules(L).select(n); } catch (e) { /* an old browser: the plural form */ }
    return (forms[rule] || forms.other).split('{0}').join(String(n));
  }

  function el(tag, attrs, children) {
    var e = document.createElement(tag);
    Object.keys(attrs || {}).forEach(function (k) {
      if (k === 'text') e.textContent = attrs[k];
      else if (k === 'on') Object.keys(attrs.on).forEach(function (ev) { e.addEventListener(ev, attrs.on[ev]); });
      else e.setAttribute(k, attrs[k]);
    });
    (children || []).forEach(function (c) { if (c != null) e.appendChild(typeof c === 'string' ? document.createTextNode(c) : c); });
    return e;
  }
  function table(heads, rows) {
    return el('table', {}, [el('thead', {}, [el('tr', {}, heads.map(function (h) { return el('th', { scope: 'col', text: h }); }))]),
      el('tbody', {}, rows)]);
  }
  function when(iso) { try { return new Date(iso).toLocaleString(L); } catch (e) { return String(iso); } }

  function get(path) {
    return fetch(API + path, { credentials: 'same-origin', headers: { Accept: 'application/json' } }).then(function (r) {
      if (!r.ok) return r.text().then(function (x) { throw new Error(r.status + ' ' + x); });
      return r.json();
    });
  }
  // CSRF: with the Helix Security Web plugin, unsafe requests need a token header; without it nothing is sent.
  function post(path) {
    var target = new URL(API + path, location.href).href;
    return fetch('../../../../api/csrf/token?url=' + encodeURIComponent(target), { credentials: 'same-origin' })
      .then(function (r) {
        var headers = { Accept: 'application/json' };
        var name = r.headers.get('X-CSRF-HEADER'), token = r.headers.get('X-CSRF-TOKEN');
        if (name && token) headers[name] = token;
        return fetch(target, { method: 'POST', credentials: 'same-origin', headers: headers });
      })
      .then(function (r) {
        if (!r.ok) return r.text().then(function (x) { throw new Error(r.status + ' ' + x); });
        return r.json();
      });
  }
  function failed(e) { window.alert(t('failed', e.message)); }

  function renderServices(o) {
    var box = document.getElementById('services');
    box.textContent = '';
    if (!o.running) { box.appendChild(el('p', { 'class': 'note', text: t('off') })); return; }
    if (!o.services.length) box.appendChild(el('p', { 'class': 'empty', text: t('noServices') }));
    else box.appendChild(table([t('name'), t('owner'), t('version'), t('pipeline'), t('status'), t('actions')],
      o.services.map(function (s) {
        var q = s.project + '.' + s.name;
        return el('tr', {}, [
          el('td', {}, [el('strong', { text: q }), s.description ? el('div', { 'class': 'note', text: s.description }) : null]),
          el('td', { text: s.owner || '' }),
          el('td', {}, [el('code', { text: s.version })]),
          el('td', {}, [el('code', { text: s.pipeline }), el('div', { 'class': 'note', text: s.step })]),
          el('td', { text: t('published') }),
          el('td', {}, [
            el('a', { href: '../../../../console/files?path=' + encodeURIComponent(s.folder), target: '_top', text: t('sharing') }), ' ',
            el('button', { 'class': 'act danger', type: 'button', text: t('unpublish'), on: { click: function () {
              if (!window.confirm(t('confirmUnpublish', q))) return;
              post('admin/services/unpublish?project=' + encodeURIComponent(s.project) + '&name=' + encodeURIComponent(s.name))
                .then(load, failed);
            } } }), ' ',
            cacheButton(o, s.project, s.name, q)
          ])
        ]);
      })));
    renderCache(o, box);
    if (o.problems && o.problems.length) {
      box.appendChild(el('h2', { text: t('problems') }));
      box.appendChild(el('ul', {}, o.problems.map(function (p) { return el('li', { 'class': 'bad', text: p }); })));
    }
  }

  /** Clear cache for one service (project and name) or all (none); off when the cache is off or holds nothing. */
  function cacheButton(o, project, name, label) {
    var c = o.cache || {};
    var held = !c.available ? null : project ? (c.services || {})[project + '.' + name] : { entries: c.entries };
    var none = !held || !held.entries;
    var attrs = { 'class': 'act', type: 'button', text: t('clearCache'),
      title: !c.available ? t('cacheOff') : none ? t('cacheEmpty') : count('cachedScans', held.entries) };
    if (none) attrs.disabled = 'disabled';
    attrs.on = { click: function () {
      if (!window.confirm(t('confirmClear', label))) return;
      post('admin/cache/clear' + (project ? '?project=' + encodeURIComponent(project) + '&name=' + encodeURIComponent(name) : ''))
        .then(load, failed);
    } };
    return el('button', attrs);
  }

  /** The cache's numbers under the services table. */
  function renderCache(o, box) {
    var c = o.cache || {};
    box.appendChild(el('h2', { text: t('cache') }));
    if (!c.available) { box.appendChild(el('p', { 'class': 'note', text: t('cacheOff') })); return; }
    box.appendChild(el('p', {}, [t('cacheLine', count('cachedScans', c.entries), mb(c.bytes), mb(c.budgetBytes), c.hits + c.shared, c.misses,
      c.evictions, c.oversize), ' ', cacheButton(o, null, null, t('allServices'))]));
  }
  /** A size people read: KB under a megabyte (a few small scans are not "0 MB"), MB above. */
  function mb(n) {
    if (n < 1048576) return Math.ceil(n / 1024).toLocaleString(L) + ' KB';
    return (n / 1048576).toLocaleString(L, { maximumFractionDigits: 1 }) + ' MB';
  }

  function renderQueries(o) {
    var box = document.getElementById('queries');
    box.textContent = '';
    if (!o.running) { box.appendChild(el('p', { 'class': 'note', text: t('off') })); return; }
    if (!o.queries.length) { box.appendChild(el('p', { 'class': 'empty', text: t('noQueries') })); return; }
    box.appendChild(table([t('id'), t('user'), t('started'), t('services'), t('phase'), t('rows'), t('sql'), t('actions')],
      o.queries.map(function (q) {
        return el('tr', {}, [el('td', { text: String(q.id) }), el('td', { text: q.user || '' }), el('td', { text: when(q.started) }),
          el('td', { text: q.services.join(', ') }), el('td', { text: q.phase }), el('td', { text: String(q.rowsRead) }),
          el('td', {}, [el('code', { text: q.sql })]),
          el('td', {}, [el('button', { 'class': 'act danger', type: 'button', text: t('cancel'), on: { click: function () {
            if (!window.confirm(t('confirmCancel', q.id, q.user))) return;
            post('admin/queries/' + q.id + '/cancel').then(load, failed);
          } } })])]);
      })));
  }

  function renderSettings(o) {
    var box = document.getElementById('settings');
    box.textContent = '';
    var s = o.settings || {};
    box.appendChild(el('p', { 'class': 'note' }, [t('file') + ': ', el('code', { text: s.file || '' }), '. ' + t('restart')]));
    var dl = el('dl');
    Object.keys(s).forEach(function (k) {
      if (k === 'file') return;
      var v = s[k];
      dl.appendChild(el('dt', { text: k }));
      dl.appendChild(el('dd', {}, [el('code', { text: Array.isArray(v) ? v.join(', ') : String(v) })]));
    });
    box.appendChild(dl);
    box.appendChild(el('h2', { text: t('driver') }));
    get('connection').then(function (c) {
      if (c.driver) box.appendChild(el('p', {}, [el('a', { href: API + 'driver', text: t('download') + ' ' + c.driver.file }),
        ' SHA-256 ', el('code', { text: c.driver.sha256 })]));
      if (c.jdbcUrl) box.appendChild(el('p', {}, [el('code', { text: c.jdbcUrl })]));
    }, function () { /* the driver is optional */ });
  }

  function loadHistory(ev) {
    if (ev) ev.preventDefault();
    var f = new FormData(document.getElementById('history-filter'));
    var q = ['limit=200'];
    f.forEach(function (v, k) { if (String(v).trim()) q.push(k + '=' + encodeURIComponent(String(v).trim())); });
    var box = document.getElementById('history-list');
    get('admin/history?' + q.join('&')).then(function (h) {
      box.textContent = '';
      if (!h.queries.length) { box.appendChild(el('p', { 'class': 'empty', text: t('noHistory') })); return; }
      box.appendChild(table([t('when'), t('user'), t('services'), t('outcome'), t('time'), t('sent'), t('plan')],
        h.queries.map(function (e) {
          return el('tr', {}, [el('td', { text: when(e.started) }), el('td', { text: e.user || '' }),
            el('td', { text: (e.scans || []).map(function (s) { return s.service; }).join(', ') }),
            el('td', { 'class': e.outcome === 'OK' ? '' : 'bad' }, [e.outcome, e.message ? el('div', { text: e.message }) : null]),
            el('td', { text: e.millis + ' ms' }), el('td', { text: String(e.rows) }),
            el('td', {}, [e.plan ? el('details', {}, [el('summary', { text: t('plan') }), el('pre', { text: e.plan })]) : null])]);
        })));
    }, failed);
  }

  function load() {
    get('admin/overview').then(function (o) {
      document.getElementById('state').textContent = o.running
        ? t('on', o.settings.port, count('serviceCount', o.services.length), o.queries.length, o.queued) : t('off');
      renderServices(o);
      renderQueries(o);
      renderSettings(o);
    }, function (e) { document.getElementById('state').textContent = t('failed', e.message); });
  }

  document.querySelectorAll('[data-t]').forEach(function (e) { e.textContent = t(e.getAttribute('data-t')); });
  var tabs = Array.prototype.slice.call(document.querySelectorAll('[role=tab]'));
  tabs.forEach(function (tab) {
    tab.addEventListener('click', function () {
      tabs.forEach(function (x) {
        var on = x === tab;
        x.setAttribute('aria-selected', String(on));
        x.tabIndex = on ? 0 : -1;
        document.getElementById(x.getAttribute('aria-controls')).hidden = !on;
      });
      if (tab.id === 'tab-history') loadHistory();
      else load();
    });
    tab.addEventListener('keydown', function (e) {
      var i = tabs.indexOf(tab);
      if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
        var next = tabs[(i + (e.key === 'ArrowRight' ? 1 : tabs.length - 1)) % tabs.length];
        next.focus();
        next.click();
      }
    });
  });
  document.getElementById('history-filter').addEventListener('submit', loadHistory);
  load();
}());
