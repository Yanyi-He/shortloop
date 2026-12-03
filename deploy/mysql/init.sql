-- Database per service: each service is the only writer of its schema.
CREATE DATABASE IF NOT EXISTS sl_video CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
CREATE DATABASE IF NOT EXISTS sl_interaction CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
CREATE USER IF NOT EXISTS 'shortloop'@'%' IDENTIFIED BY 'shortloop-dev';
GRANT ALL PRIVILEGES ON sl_video.* TO 'shortloop'@'%';
GRANT ALL PRIVILEGES ON sl_interaction.* TO 'shortloop'@'%';
