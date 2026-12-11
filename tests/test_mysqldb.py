from strider.db.mysqldb import MysqlDB


db = MysqlDB(
    ip="localhost", port=3306, db="strider", user_name="strider", user_pass="strider123", set_session=["SET time_zone='+08:00'"]
)

MysqlDB.from_url("mysql://strider:strider123@localhost:3306/strider?charset=utf8mb4")

result = db.find("SELECT @@global.time_zone, @@session.time_zone, date_format(NOW(), '%Y-%m-%d %H:%i:%s')")
print(f"Database timezone info: {result}")