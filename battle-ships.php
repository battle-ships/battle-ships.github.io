<?php
// Battleship backend: JSON actions via POST (register, ready, shoot, quit),
// state via GET ?action=state, live updates via Server-Sent Events (?action=stream).
// Server is authoritative; state lives in one JSON file protected by flock().

const FLEET = ['carrier' => 5, 'battleship' => 4, 'cruiser' => 3, 'submarine' => 3, 'destroyer' => 2];
const SIZE = 10;
const STREAM_SECONDS = 25;   // bounded connection; EventSource reconnects automatically
const HEARTBEAT = 10;
const GAME_TTL = 7200;       // abandoned/expired matches are removed
const WAIT_TTL = 120;        // a waiting player that stopped reconnecting is dropped

$dir = sys_get_temp_dir() . '/battle-ships';
if (!is_dir($dir)) @mkdir($dir, 0700, true);
define('STATE_FILE', $dir . '/state.json');
define('LOCK_FILE', $dir . '/state.lock');

function load(): array {
    $s = is_file(STATE_FILE) ? json_decode((string)file_get_contents(STATE_FILE), true) : null;
    return is_array($s) ? $s + ['players' => [], 'games' => [], 'waiting' => null]
                        : ['players' => [], 'games' => [], 'waiting' => null];
}

// Run $fn(&$state) under an exclusive lock; write atomically (temp file + rename).
function mutate(callable $fn) {
    $lock = fopen(LOCK_FILE, 'c');
    flock($lock, LOCK_EX);
    try {
        $state = load();
        cleanup($state);
        $result = $fn($state);
        $tmp = STATE_FILE . '.' . bin2hex(random_bytes(4));
        file_put_contents($tmp, json_encode($state));
        rename($tmp, STATE_FILE);
        return $result;
    } finally {
        flock($lock, LOCK_UN);
        fclose($lock);
    }
}

function cleanup(array &$s): void {
    $now = time();
    foreach ($s['games'] as $id => $g) {
        if ($now - $g['updated'] > GAME_TTL) unset($s['games'][$id]);
    }
    foreach ($s['players'] as $t => $p) {
        if ($now - $p['seen'] > GAME_TTL || ($p['game'] && !isset($s['games'][$p['game']]))) unset($s['players'][$t]);
    }
    if ($s['waiting'] && (!isset($s['players'][$s['waiting']]) || $now - $s['players'][$s['waiting']]['seen'] > WAIT_TTL)) {
        $s['waiting'] = null;
    }
}

function out($data, int $code = 200): void {
    http_response_code($code);
    header('Content-Type: application/json');
    header('Cache-Control: no-store');
    echo json_encode($data);
    exit;
}

function shipCells(array $ship): array {
    $cells = [];
    for ($i = 0; $i < $ship['size']; $i++) {
        $cells[] = [$ship['x'] + ($ship['vertical'] ? 0 : $i), $ship['y'] + ($ship['vertical'] ? $i : 0)];
    }
    return $cells;
}

// Validate a submitted fleet; returns normalized ships or null.
function validFleet($ships): ?array {
    if (!is_array($ships) || count($ships) !== count(FLEET)) return null;
    $seen = [];
    $used = [];
    $clean = [];
    foreach ($ships as $sh) {
        if (!is_array($sh) || !isset($sh['name'], $sh['x'], $sh['y']) || !is_string($sh['name'])) return null;
        $name = $sh['name'];
        if (!isset(FLEET[$name]) || isset($seen[$name])) return null;
        if (!is_int($sh['x']) || !is_int($sh['y'])) return null;
        $seen[$name] = true;
        $ship = ['name' => $name, 'size' => FLEET[$name], 'x' => $sh['x'], 'y' => $sh['y'], 'vertical' => !empty($sh['vertical'])];
        foreach (shipCells($ship) as [$x, $y]) {
            if ($x < 0 || $y < 0 || $x >= SIZE || $y >= SIZE || isset($used["$x,$y"])) return null;
            $used["$x,$y"] = true;
        }
        $clean[] = $ship;
    }
    return $clean;
}

function other(array $g, string $t): string {
    return $g['players'][0] === $t ? $g['players'][1] : $g['players'][0];
}

function sunkShips(array $g, string $owner): array {
    $hits = [];
    foreach ($g['shots'][other($g, $owner)] as $sh) if ($sh['hit']) $hits["{$sh['x']},{$sh['y']}"] = true;
    $sunk = [];
    foreach ($g['ships'][$owner] ?? [] as $ship) {
        $all = true;
        foreach (shipCells($ship) as [$x, $y]) if (!isset($hits["$x,$y"])) $all = false;
        if ($all) $sunk[] = $ship;
    }
    return $sunk;
}

// Per-player view. Never includes the opponent's unsunk ship positions.
function view(array $s, string $t): ?array {
    if (!isset($s['players'][$t])) return null;
    $p = $s['players'][$t];
    $v = ['phase' => 'waiting', 'name' => $p['name'], 'version' => 0];
    if (!$p['game']) return $v;
    $g = $s['games'][$p['game']];
    $o = other($g, $t);
    $ver = $g['version'];
    $last = $g['last'];
    if ($last) $last['by'] = $last['by'] === $t ? 'me' : 'opp';
    return [
        'phase' => $g['phase'],
        'version' => $ver,
        'name' => $p['name'],
        'opponent' => $s['players'][$o]['name'] ?? '?',
        'ready' => !empty($g['ready'][$t]),
        'opponentReady' => !empty($g['ready'][$o]),
        'myTurn' => $g['phase'] === 'battle' && $g['turn'] === $t,
        'winner' => $g['winner'] === null ? null : ($g['winner'] === $t ? 'me' : 'opp'),
        'reason' => $g['reason'],
        'myShips' => $g['ships'][$t] ?? [],
        'incoming' => $g['shots'][$o],
        'outgoing' => $g['shots'][$t],
        'opponentSunk' => sunkShips($g, $o),
        'last' => $last,
    ];
}

function touch_game(array &$g): void {
    $g['version']++;
    $g['updated'] = time();
}

$action = $_GET['action'] ?? '';
$body = json_decode((string)file_get_contents('php://input'), true);
if (!is_array($body)) $body = [];
$token = (string)($body['token'] ?? $_GET['token'] ?? '');

if ($action === 'stream') {
    if (!mutate(function (&$s) use ($token) {
        if (!isset($s['players'][$token])) return false;
        $s['players'][$token]['seen'] = time();
        return true;
    })) { http_response_code(404); exit; }

    header('Content-Type: text/event-stream');
    header('Cache-Control: no-store');
    header('X-Accel-Buffering: no');
    while (ob_get_level()) ob_end_clean();
    ini_set('zlib.output_compression', '0');
    set_time_limit(STREAM_SECONDS + 15);
    echo "retry: 1000\n\n";
    $start = $lastBeat = time();
    $sent = null;
    while (time() - $start < STREAM_SECONDS && !connection_aborted()) {
        clearstatcache();
        $v = view(load(), $token);
        if ($v === null) { echo "event: gone\ndata: {}\n\n"; flush(); break; }
        $key = json_encode([$v['phase'], $v['version']]);
        if ($key !== $sent) {
            $sent = $key;
            echo "event: state\ndata: " . json_encode($v) . "\n\n";
            $lastBeat = time();
        } elseif (time() - $lastBeat >= HEARTBEAT) {
            echo ": heartbeat\n\n";
            $lastBeat = time();
        }
        flush();
        usleep(400000);
    }
    exit;
}

if ($action === 'state') {
    $v = view(load(), $token);
    $v === null ? out(['error' => 'unknown token'], 404) : out($v);
}

if ($_SERVER['REQUEST_METHOD'] !== 'POST') out(['error' => 'POST required'], 405);

switch ($action) {
    case 'register':
        $name = trim(preg_replace('/[\x00-\x1f\x7f<>]/u', '', (string)($body['name'] ?? '')));
        if (mb_strlen($name) < 1 || mb_strlen($name) > 20) out(['error' => 'Name must be 1-20 characters'], 400);
        $new = bin2hex(random_bytes(16));
        mutate(function (&$s) use ($new, $name) {
            $s['players'][$new] = ['name' => $name, 'game' => null, 'seen' => time()];
            $w = $s['waiting'];
            if ($w && $w !== $new) {
                $id = bin2hex(random_bytes(8));
                $pair = [$w, $new];
                $s['games'][$id] = [
                    'players' => $pair, 'phase' => 'placing', 'ships' => [], 'ready' => [],
                    'shots' => [$w => [], $new => []], 'turn' => $pair[random_int(0, 1)],
                    'winner' => null, 'reason' => null, 'last' => null, 'version' => 1, 'updated' => time(),
                ];
                $s['players'][$w]['game'] = $id;
                $s['players'][$new]['game'] = $id;
                $s['waiting'] = null;
            } else {
                $s['waiting'] = $new;
            }
        });
        out(['token' => $new]);

    case 'ready':
    case 'shoot':
    case 'quit':
        $res = mutate(function (&$s) use ($action, $token, $body) {
            if (!isset($s['players'][$token])) return [404, 'Unknown player'];
            $p = &$s['players'][$token];
            $p['seen'] = time();
            if (!$p['game']) {
                if ($action === 'quit') { $s['waiting'] = null; unset($s['players'][$token]); return [200, null]; }
                return [409, 'No opponent yet'];
            }
            $g = &$s['games'][$p['game']];
            if ($g['phase'] === 'over') return [$action === 'quit' ? 200 : 409, $action === 'quit' ? null : 'Game over'];
            $opp = other($g, $token);

            if ($action === 'quit') {
                $g['phase'] = 'over'; $g['winner'] = $opp; $g['reason'] = 'quit';
                touch_game($g);
                return [200, null];
            }
            if ($action === 'ready') {
                if ($g['phase'] !== 'placing' || !empty($g['ready'][$token])) return [409, 'Cannot place now'];
                $fleet = validFleet($body['ships'] ?? null);
                if (!$fleet) return [400, 'Illegal fleet placement'];
                $g['ships'][$token] = $fleet;
                $g['ready'][$token] = true;
                if (!empty($g['ready'][$opp])) $g['phase'] = 'battle';
                touch_game($g);
                return [200, null];
            }
            // shoot
            if ($g['phase'] !== 'battle') return [409, 'Battle has not started'];
            if ($g['turn'] !== $token) return [409, 'Not your turn'];
            $x = $body['x'] ?? null; $y = $body['y'] ?? null;
            if (!is_int($x) || !is_int($y) || $x < 0 || $y < 0 || $x >= SIZE || $y >= SIZE) return [400, 'Invalid cell'];
            foreach ($g['shots'][$token] as $sh) if ($sh['x'] === $x && $sh['y'] === $y) return [409, 'Already shot there'];
            $before = array_column(sunkShips($g, $opp), 'name');
            $hit = false;
            foreach ($g['ships'][$opp] as $ship) foreach (shipCells($ship) as [$cx, $cy]) if ($cx === $x && $cy === $y) $hit = true;
            $g['shots'][$token][] = ['x' => $x, 'y' => $y, 'hit' => $hit];
            $sunk = sunkShips($g, $opp);
            $name = array_values(array_diff(array_column($sunk, 'name'), $before))[0] ?? null;
            $g['last'] = ['by' => $token, 'x' => $x, 'y' => $y, 'hit' => $hit, 'sunk' => $name];
            if (count($sunk) === count(FLEET)) {
                $g['phase'] = 'over'; $g['winner'] = $token; $g['reason'] = 'fleet';
            } else {
                $g['turn'] = $opp;
            }
            touch_game($g);
            return [200, null];
        });
        $res[0] === 200 ? out(['ok' => true]) : out(['error' => $res[1]], $res[0]);

    default:
        out(['error' => 'Unknown action'], 400);
}
