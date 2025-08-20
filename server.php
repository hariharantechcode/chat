<?php
require __DIR__ . '/vendor/autoload.php'; // Don't miss this

use Ratchet\Server\IoServer;
use Ratchet\Http\HttpServer;
use Ratchet\WebSocket\WsServer;
use MyApp\Chat;

$server = IoServer::factory(
    new HttpServer(
        new WsServer(
            new Chat()
        )
    ),
    8080
);

echo "WebSocket Server running at ws://localhost:8080\n";
$server->run();
