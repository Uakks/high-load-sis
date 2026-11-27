# Generated-style client stub and server bindings for leaderboard.proto.
# Regenerate both *_pb2 files with grpc_tools.protoc after editing the .proto file.
import grpc
import leaderboard_pb2 as leaderboard__pb2


class LeaderboardStub:
    def __init__(self, channel):
        self.SubmitScore = channel.unary_unary(
            '/Leaderboard/SubmitScore',
            request_serializer=leaderboard__pb2.ScoreRequest.SerializeToString,
            response_deserializer=leaderboard__pb2.ScoreReply.FromString,
        )
        self.GetTop = channel.unary_unary(
            '/Leaderboard/GetTop',
            request_serializer=leaderboard__pb2.TopRequest.SerializeToString,
            response_deserializer=leaderboard__pb2.TopReply.FromString,
        )
        self.GetRank = channel.unary_unary(
            '/Leaderboard/GetRank',
            request_serializer=leaderboard__pb2.RankRequest.SerializeToString,
            response_deserializer=leaderboard__pb2.RankReply.FromString,
        )


class LeaderboardServicer:
    def SubmitScore(self, request, context):
        context.abort(grpc.StatusCode.UNIMPLEMENTED, 'Not implemented')

    def GetTop(self, request, context):
        context.abort(grpc.StatusCode.UNIMPLEMENTED, 'Not implemented')

    def GetRank(self, request, context):
        context.abort(grpc.StatusCode.UNIMPLEMENTED, 'Not implemented')


def add_LeaderboardServicer_to_server(servicer, server):
    handlers = {
        'SubmitScore': grpc.unary_unary_rpc_method_handler(
            servicer.SubmitScore,
            request_deserializer=leaderboard__pb2.ScoreRequest.FromString,
            response_serializer=leaderboard__pb2.ScoreReply.SerializeToString,
        ),
        'GetTop': grpc.unary_unary_rpc_method_handler(
            servicer.GetTop,
            request_deserializer=leaderboard__pb2.TopRequest.FromString,
            response_serializer=leaderboard__pb2.TopReply.SerializeToString,
        ),
        'GetRank': grpc.unary_unary_rpc_method_handler(
            servicer.GetRank,
            request_deserializer=leaderboard__pb2.RankRequest.FromString,
            response_serializer=leaderboard__pb2.RankReply.SerializeToString,
        ),
    }
    server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler('Leaderboard', handlers),))
