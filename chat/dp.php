
<?php
$this->mysqli = new mysqli("localhost", "root", "", "chatdb");

if ($this->mysqli->connect_error) {
    die("MySQLi Connection failed: " . $this->mysqli->connect_error);
}
?>