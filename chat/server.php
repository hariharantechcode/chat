<?php
require 'vendor/autoload.php';

use Ratchet\MessageComponentInterface;
use Ratchet\ConnectionInterface;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;
use React\EventLoop\Factory as EventLoopFactory;
use React\Socket\Server as ReactServer;
use Ratchet\Http\HttpServer;
use Ratchet\WebSocket\WsServer;
use Ratchet\Server\IoServer;

class Chat implements MessageComponentInterface {
    protected $clients;
    protected $userMap;
    protected $channel;
    protected $mysqli;

    public function __construct($loop) {
        $this->clients = new \SplObjectStorage;
        $this->userMap = [];

        // Connect to RabbitMQ
        $connection = new AMQPStreamConnection('localhost', 5672, 'guest', 'guest');
        $this->channel = $connection->channel();
        $this->channel->queue_declare('chat_queue', false, false, false, false);

        // Consume messages from RabbitMQ
        $this->channel->basic_consume('chat_queue', '', false, true, false, false, function ($msg) {
            $this->broadcast($msg->body);
        });

        // Periodic check for messages in RabbitMQ
        $loop->addPeriodicTimer(0.1, function () {
            $this->channel->wait(null, true);
        });

        // Connect to MySQL using MySQLi
        $this->mysqli = new mysqli("localhost", "root", "", "chatdb");
        if ($this->mysqli->connect_error) {
            die("MySQLi Connection failed: " . $this->mysqli->connect_error);
        }

        echo "WebSocket server started with RabbitMQ and MySQLi\n";
    }

    public function onOpen(ConnectionInterface $conn) {
        $this->clients->attach($conn);
        echo "New connection: {$conn->resourceId}\n";
    }

    public function onMessage(ConnectionInterface $from, $msg) {
        $data = json_decode($msg, true);

        if (isset($data['type']) && $data['type'] === 'register') {
            $this->userMap[$data['user_id']] = $from;
            echo "User {$data['user_id']} registered with connection {$from->resourceId}\n";
        } else {
            $amqpMsg = new AMQPMessage(json_encode($data));
            $this->channel->basic_publish($amqpMsg, '', 'chat_queue');
        }
    }

    public function onClose(ConnectionInterface $conn) {
        foreach ($this->userMap as $userId => $userConn) {
            if ($userConn === $conn) {
                unset($this->userMap[$userId]);
                echo "User $userId disconnected\n";
                break;
            }
        }

        $this->clients->detach($conn);
    }

    public function onError(ConnectionInterface $conn, \Exception $e) {
        echo "Error: {$e->getMessage()}\n";
        $conn->close();
    }

    private function broadcast($msg) {
        $data = json_decode($msg, true);
        $message = $data['message'] ?? '';
        $sender_id = $data['sender_id'] ?? null;
        $receiver_id = $data['receiver_id'] ?? null;
        $group_ids = $data['group_ids'] ?? [];

        // Save to DB (MySQLi)
        $this->saveMessage($sender_id, $receiver_id, $group_ids, $message);

        // Send to direct receiver
        if ($receiver_id && isset($this->userMap[$receiver_id])) {
            $this->userMap[$receiver_id]->send(json_encode([
                'from' => $sender_id,
                'message' => $message
            ]));
        }

        // Send to group users
        if (!empty($group_ids)) {
            foreach ($group_ids as $gid) {
                if (isset($this->userMap[$gid]) && $gid != $sender_id) {
                    $this->userMap[$gid]->send(json_encode([
                        'from' => $sender_id,
                        'message' => $message
                    ]));
                }
            }
        }
    }

    private function saveMessage($sender_id, $receiver_id, $group_ids, $message) {
        if ($receiver_id) {
            $stmt = $this->mysqli->prepare("INSERT INTO messages (sender_id, receiver_id, message) VALUES (?, ?, ?)");
            $stmt->bind_param("iis", $sender_id, $receiver_id, $message);
            $stmt->execute();
            $stmt->close();
        } elseif (!empty($group_ids)) {
            foreach ($group_ids as $gid) {
                $stmt = $this->mysqli->prepare("INSERT INTO messages (sender_id, receiver_id, message) VALUES (?, ?, ?)");
                $stmt->bind_param("iis", $sender_id, $gid, $message);
                $stmt->execute();
                $stmt->close();
            }
        }
    }
}

// Start server
$loop = EventLoopFactory::create();
$chat = new Chat($loop);
$webSock = new ReactServer('0.0.0.0:8080', $loop);

$server = new IoServer(
    new HttpServer(
        new WsServer($chat)
    ),
    $webSock,
    $loop
);

$loop->run();
