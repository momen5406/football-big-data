##### **to reset project :**



**cd "C:\\Users\\ETG\\Desktop\\Nour Uni\\3rd Year\\1st Semester\\Big data\\football-big-data"**



**docker compose down -v --remove-orphans**



**-------------------------------------------------------**

##### **اتاكد انه فضي :**


**docker ps -a**

**docker volume ls**


**----------------------------------------------------**

**اشغل البروجكت :**

---

**docker compose up -d**

**----------------------------------------------------**



##### **spark on :**



**docker logs -f football-spark --tail 5**

**---------------------------------------------------**

**اتاكد انه شغال :
docker exec -it football-mysql mysql -uroot -proot -e "USE football; SHOW CREATE TABLE goals\_by\_half\\G SHOW GLOBAL STATUS LIKE 'Com\_truncate'; SELECT \* FROM goals\_by\_half ORDER BY half\_order; SELECT \* FROM goals\_by\_interval ORDER BY interval\_order; SELECT COUNT(\*) FROM match\_events;"**

