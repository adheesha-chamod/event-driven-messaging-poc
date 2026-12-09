-- One database per service, as in the target design.
CREATE DATABASE IF NOT EXISTS booking;
CREATE DATABASE IF NOT EXISTS notifications;
CREATE DATABASE IF NOT EXISTS reporting;

CREATE USER IF NOT EXISTS 'poc'@'%' IDENTIFIED BY 'poc';
GRANT ALL PRIVILEGES ON booking.* TO 'poc'@'%';
GRANT ALL PRIVILEGES ON notifications.* TO 'poc'@'%';
GRANT ALL PRIVILEGES ON reporting.* TO 'poc'@'%';
