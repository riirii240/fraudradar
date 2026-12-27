-- FraudRadar MA - F12 : decisions de l'analyste
USE fraudradar;

CREATE TABLE IF NOT EXISTS decision_alerte (
    id_decision   INT AUTO_INCREMENT PRIMARY KEY,
    id_alerte     BIGINT NOT NULL,   -- meme type que alerte.id_alerte (BIGINT)
    decision      ENUM('CONFIRMEE','REJETEE','A_VERIFIER') NOT NULL,
    commentaire   VARCHAR(255),
    date_decision DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (id_alerte) REFERENCES alerte(id_alerte)
);