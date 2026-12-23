-- The legacy uniqueness check counts table tags without the time index: 128 tags pass,
-- and a 129-tag table fails fast while planning, even with no rows.
CREATE TABLE wide_label_limit (
  ts TIMESTAMP(3) TIME INDEX,
  tag_0 STRING NULL, tag_1 STRING NULL, tag_2 STRING NULL, tag_3 STRING NULL, tag_4 STRING NULL, tag_5 STRING NULL,
  tag_6 STRING NULL, tag_7 STRING NULL, tag_8 STRING NULL, tag_9 STRING NULL, tag_10 STRING NULL, tag_11 STRING NULL,
  tag_12 STRING NULL, tag_13 STRING NULL, tag_14 STRING NULL, tag_15 STRING NULL, tag_16 STRING NULL, tag_17 STRING NULL,
  tag_18 STRING NULL, tag_19 STRING NULL, tag_20 STRING NULL, tag_21 STRING NULL, tag_22 STRING NULL, tag_23 STRING NULL,
  tag_24 STRING NULL, tag_25 STRING NULL, tag_26 STRING NULL, tag_27 STRING NULL, tag_28 STRING NULL, tag_29 STRING NULL,
  tag_30 STRING NULL, tag_31 STRING NULL, tag_32 STRING NULL, tag_33 STRING NULL, tag_34 STRING NULL, tag_35 STRING NULL,
  tag_36 STRING NULL, tag_37 STRING NULL, tag_38 STRING NULL, tag_39 STRING NULL, tag_40 STRING NULL, tag_41 STRING NULL,
  tag_42 STRING NULL, tag_43 STRING NULL, tag_44 STRING NULL, tag_45 STRING NULL, tag_46 STRING NULL, tag_47 STRING NULL,
  tag_48 STRING NULL, tag_49 STRING NULL, tag_50 STRING NULL, tag_51 STRING NULL, tag_52 STRING NULL, tag_53 STRING NULL,
  tag_54 STRING NULL, tag_55 STRING NULL, tag_56 STRING NULL, tag_57 STRING NULL, tag_58 STRING NULL, tag_59 STRING NULL,
  tag_60 STRING NULL, tag_61 STRING NULL, tag_62 STRING NULL, tag_63 STRING NULL, tag_64 STRING NULL, tag_65 STRING NULL,
  tag_66 STRING NULL, tag_67 STRING NULL, tag_68 STRING NULL, tag_69 STRING NULL, tag_70 STRING NULL, tag_71 STRING NULL,
  tag_72 STRING NULL, tag_73 STRING NULL, tag_74 STRING NULL, tag_75 STRING NULL, tag_76 STRING NULL, tag_77 STRING NULL,
  tag_78 STRING NULL, tag_79 STRING NULL, tag_80 STRING NULL, tag_81 STRING NULL, tag_82 STRING NULL, tag_83 STRING NULL,
  tag_84 STRING NULL, tag_85 STRING NULL, tag_86 STRING NULL, tag_87 STRING NULL, tag_88 STRING NULL, tag_89 STRING NULL,
  tag_90 STRING NULL, tag_91 STRING NULL, tag_92 STRING NULL, tag_93 STRING NULL, tag_94 STRING NULL, tag_95 STRING NULL,
  tag_96 STRING NULL, tag_97 STRING NULL, tag_98 STRING NULL, tag_99 STRING NULL, tag_100 STRING NULL, tag_101 STRING NULL,
  tag_102 STRING NULL, tag_103 STRING NULL, tag_104 STRING NULL, tag_105 STRING NULL, tag_106 STRING NULL, tag_107 STRING NULL,
  tag_108 STRING NULL, tag_109 STRING NULL, tag_110 STRING NULL, tag_111 STRING NULL, tag_112 STRING NULL, tag_113 STRING NULL,
  tag_114 STRING NULL, tag_115 STRING NULL, tag_116 STRING NULL, tag_117 STRING NULL, tag_118 STRING NULL, tag_119 STRING NULL,
  tag_120 STRING NULL, tag_121 STRING NULL, tag_122 STRING NULL, tag_123 STRING NULL, tag_124 STRING NULL, tag_125 STRING NULL,
  tag_126 STRING NULL, tag_127 STRING NULL, tag_128 STRING NULL,
  val DOUBLE,
  PRIMARY KEY(
    tag_0, tag_1, tag_2, tag_3, tag_4, tag_5, tag_6, tag_7,
    tag_8, tag_9, tag_10, tag_11, tag_12, tag_13, tag_14, tag_15,
    tag_16, tag_17, tag_18, tag_19, tag_20, tag_21, tag_22, tag_23,
    tag_24, tag_25, tag_26, tag_27, tag_28, tag_29, tag_30, tag_31,
    tag_32, tag_33, tag_34, tag_35, tag_36, tag_37, tag_38, tag_39,
    tag_40, tag_41, tag_42, tag_43, tag_44, tag_45, tag_46, tag_47,
    tag_48, tag_49, tag_50, tag_51, tag_52, tag_53, tag_54, tag_55,
    tag_56, tag_57, tag_58, tag_59, tag_60, tag_61, tag_62, tag_63,
    tag_64, tag_65, tag_66, tag_67, tag_68, tag_69, tag_70, tag_71,
    tag_72, tag_73, tag_74, tag_75, tag_76, tag_77, tag_78, tag_79,
    tag_80, tag_81, tag_82, tag_83, tag_84, tag_85, tag_86, tag_87,
    tag_88, tag_89, tag_90, tag_91, tag_92, tag_93, tag_94, tag_95,
    tag_96, tag_97, tag_98, tag_99, tag_100, tag_101, tag_102, tag_103,
    tag_104, tag_105, tag_106, tag_107, tag_108, tag_109, tag_110, tag_111,
    tag_112, tag_113, tag_114, tag_115, tag_116, tag_117, tag_118, tag_119,
    tag_120, tag_121, tag_122, tag_123, tag_124, tag_125, tag_126, tag_127,
    tag_128
  )
);

-- Default route (legacy): rewriting an existing tag runs the check over all 129 tags.
TQL EVAL (0, 0, '1s') label_replace(wide_label_limit, "tag_0", "x", "tag_0", ".*");

-- A ranking `without` a label the table lacks partitions by all 129 tags.
TQL EVAL (0, 0, '1s') topk without (container) (1, wide_label_limit);

-- Adding a new label to the same table does not run the check; sum keeps the output narrow.
TQL EVAL (0, 0, '1s') sum(label_replace(wide_label_limit, "extra", "x", "tag_0", ".*"));

-- Native route control: the same wide rewrite succeeds. The default SQLness protocol is
-- stateless gRPC, whose query context is per request, so the session SET needs MySQL.
-- SQLNESS PROTOCOL MYSQL
SET query.experimental_native_promql = true;
-- SQLNESS PROTOCOL MYSQL
TQL EVAL (0, 0, '1s') sum(label_replace(wide_label_limit, "tag_0", "x", "tag_0", ".*"));
-- SQLNESS PROTOCOL MYSQL
SET query.experimental_native_promql = false;

DROP TABLE wide_label_limit;
