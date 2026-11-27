# Generated from leaderboard.proto. Do not edit manually.
# Generated using the modern protobuf descriptor-builder API.
from google.protobuf import descriptor as _descriptor
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder

_sym_db = _symbol_database.Default()
DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(b'\n\x11leaderboard.proto"G\n\x0cScoreRequest\x12\x15\n\rsubmission_id\x18\x01 \x01(\t\x12\x11\n\tplayer_id\x18\x02 \x01(\t\x12\r\n\x05score\x18\x03 \x01(\x03"3\n\nScoreReply\x12\x12\n\nbest_score\x18\x01 \x01(\x03\x12\x11\n\tduplicate\x18\x02 \x01(\x08"\x17\n\nTopRequest\x12\t\n\x01n\x18\x01 \x01(\x05"7\n\x05Entry\x12\x11\n\tplayer_id\x18\x01 \x01(\t\x12\r\n\x05score\x18\x02 \x01(\x03\x12\x0c\n\x04rank\x18\x03 \x01(\x05"#\n\x08TopReply\x12\x17\n\x07entries\x18\x01 \x03(\x0b2\x06.Entry" \n\x0bRankRequest\x12\x11\n\tplayer_id\x18\x01 \x01(\t"(\n\tRankReply\x12\x0c\n\x04rank\x18\x01 \x01(\x05\x12\r\n\x05score\x18\x02 \x01(\x032\x7f\n\x0bLeaderboard\x12)\n\x0bSubmitScore\x12\r.ScoreRequest\x1a\x0b.ScoreReply\x12 \n\x06GetTop\x12\x0b.TopRequest\x1a\t.TopReply\x12#\n\x07GetRank\x12\x0c.RankRequest\x1a\n.RankReplyb\x06proto3')
_builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, globals())
_builder.BuildTopDescriptorsAndMessages(DESCRIPTOR, 'leaderboard_pb2', globals())
