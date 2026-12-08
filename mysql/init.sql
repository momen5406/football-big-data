USE football;

CREATE TABLE IF NOT EXISTS goals_by_interval (
  time_interval VARCHAR(10) NOT NULL,
  interval_order INT NOT NULL PRIMARY KEY,
  goals BIGINT NOT NULL);

CREATE TABLE IF NOT EXISTS goals_by_half (
  half VARCHAR(20) NOT NULL,
  half_order INT NOT NULL PRIMARY KEY,
  goals BIGINT NOT NULL);

CREATE TABLE IF NOT EXISTS home_away_stats (
  team_side VARCHAR(10) NOT NULL PRIMARY KEY,
  goals BIGINT, yellow_cards BIGINT, red_cards BIGINT);

CREATE TABLE IF NOT EXISTS top_scorers (
  player_id BIGINT NOT NULL PRIMARY KEY,
  player_name VARCHAR(255), team_name VARCHAR(255),
  goals BIGINT NOT NULL);

CREATE TABLE IF NOT EXISTS team_cards (
  team_id BIGINT NOT NULL PRIMARY KEY,
  team_name VARCHAR(255),
  yellow_cards BIGINT, red_cards BIGINT);