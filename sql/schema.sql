-- ==========================================================================
-- FraudRadar MA - schema de la base MySQL (XAMPP / phpMyAdmin)
-- Execution : phpMyAdmin > Importer ce fichier, ou
--             mysql -u root < sql/schema.sql
-- Les tables kpi_*, profil_compte, score_* sont creees par Spark (mode overwrite).
-- ==========================================================================
DROP DATABASE IF EXISTS fraudradar;
CREATE DATABASE fraudradar CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE fraudradar;

CREATE TABLE ville (
    id_ville      INT PRIMARY KEY,
    nom           VARCHAR(60)  NOT NULL,
    region        VARCHAR(80)  NOT NULL
);

CREATE TABLE client (
    id_client        INT PRIMARY KEY,
    nom              VARCHAR(60) NOT NULL,
    prenom           VARCHAR(60) NOT NULL,
    sexe             CHAR(1)     NOT NULL,
    date_naissance   DATE,
    id_ville         INT         NOT NULL,
    segment          VARCHAR(20) NOT NULL,      -- STANDARD / PREMIUM / JEUNE
    date_inscription DATE        NOT NULL,
    FOREIGN KEY (id_ville) REFERENCES ville(id_ville)
);

CREATE TABLE compte (
    id_compte          VARCHAR(10) PRIMARY KEY,
    id_client          INT          NOT NULL,
    type_compte        VARCHAR(15)  NOT NULL,   -- PARTICULIER / MARCHAND / AGENT
    date_ouverture     DATE         NOT NULL,
    statut             VARCHAR(15)  NOT NULL,
    plafond_journalier DECIMAL(12,2) NOT NULL,
    device_habituel    VARCHAR(20)  NOT NULL,
    FOREIGN KEY (id_client) REFERENCES client(id_client)
);

CREATE TABLE transaction (
    id_transaction   VARCHAR(10) PRIMARY KEY,   -- T... historique, S... flux temps reel
    horodatage       DATETIME     NOT NULL,
    type_transaction VARCHAR(15)  NOT NULL,     -- TRANSFERT PAIEMENT RETRAIT DEPOT FACTURE RECHARGE
    id_compte_source VARCHAR(10)  NOT NULL,
    id_compte_dest   VARCHAR(10)  NOT NULL,
    montant          DECIMAL(14,2) NOT NULL,
    canal            VARCHAR(10)  NOT NULL,     -- APP / USSD / AGENT
    id_ville         INT          NOT NULL,
    device_id        VARCHAR(20)  NOT NULL,
    solde_avant      DECIMAL(14,2) NOT NULL,
    solde_apres      DECIMAL(14,2) NOT NULL,
    is_fraud         TINYINT      NOT NULL,     -- etiquette (verite terrain), jamais une variable d'entree
    type_fraude      VARCHAR(30),
    FOREIGN KEY (id_compte_source) REFERENCES compte(id_compte),
    FOREIGN KEY (id_compte_dest)   REFERENCES compte(id_compte),
    FOREIGN KEY (id_ville)         REFERENCES ville(id_ville),
    INDEX idx_tx_source (id_compte_source, horodatage),
    INDEX idx_tx_dest (id_compte_dest)
);

CREATE TABLE alerte (
    id_alerte      BIGINT AUTO_INCREMENT PRIMARY KEY,
    id_transaction VARCHAR(10)  NOT NULL,
    date_alerte    DATETIME     NOT NULL,
    regle          VARCHAR(255) NOT NULL,       -- regles declenchees, ex. "R2_FRACTIONNEMENT|ML"
    score          DOUBLE       NOT NULL,       -- score de risque (0 a 1 en STREAMING, 0 a 4 en BATCH_REGLES)
    proba_ml       DOUBLE       NOT NULL,       -- couche 1 : probabilite du Random Forest
    nb_regles      INT          NOT NULL,       -- couche 2 : nombre de regles marocaines declenchees
    niveau         VARCHAR(10)  NOT NULL,       -- ELEVE / MOYEN / FAIBLE
    source         VARCHAR(20)  NOT NULL,       -- BATCH_REGLES / STREAMING
    FOREIGN KEY (id_transaction) REFERENCES transaction(id_transaction)
);
CREATE TABLE decision_alerte (
    id_decision   INT AUTO_INCREMENT PRIMARY KEY,
    id_alerte     BIGINT NOT NULL,   -- meme type que alerte.id_alerte (BIGINT)
    decision      ENUM('CONFIRMEE','REJETEE','A_VERIFIER') NOT NULL,
    commentaire   VARCHAR(255),
    date_decision DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (id_alerte) REFERENCES alerte(id_alerte)
);