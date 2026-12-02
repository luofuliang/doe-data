-- 规则实例表：管理平台 RuleSystemMetaDaoImpl 写入，规则引擎 RuleEngine 通过 mysql-cdc 读取
-- rule_profile_user_bitmap 存放序列化后的画像人群 RoaringBitmap，人群较大时可达数 MB，因此用 longblob
-- creator_name 和 rule_param_json 中有中文，字符集用 utf8mb4

USE rtmk;

DROP TABLE IF EXISTS `rule_instance_definition`;
CREATE TABLE `rule_instance_definition` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `rule_id` varchar(50) DEFAULT NULL,
  `rule_model_id` int(11) DEFAULT NULL,
  `rule_profile_user_bitmap` longblob,
  `caculator_groovy_code` text,
  `rule_param_json` text,
  `creator_name` varchar(255) DEFAULT NULL,
  `rule_status` int(11) DEFAULT NULL,
  `create_time` datetime DEFAULT NULL,
  `update_time` datetime DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
