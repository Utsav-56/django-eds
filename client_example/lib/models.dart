import 'package:uuid/uuid.dart';

class EDSEvent {
  final String event;
  final Map<String, dynamic> params;
  final String? channel;
  final bool broadcast;
  final String msgId;

  EDSEvent({
    required this.event,
    required this.params,
    this.channel,
    this.broadcast = false,
    String? msgId,
  }) : msgId = msgId ?? const Uuid().v4();

  Map<String, dynamic> toJson() => {
    'event': event,
    'params': params,
    'channel': channel,
    'broadcast': broadcast,
    'msgId': msgId,
  };
}

class EDSServerMessage {
  final String event;
  final dynamic data;
  final String? channelId;
  final String msgId;

  EDSServerMessage({
    required this.event,
    required this.data,
    this.channelId,
    required this.msgId,
  });

  factory EDSServerMessage.fromJson(Map<String, dynamic> json) {
    return EDSServerMessage(
      event: json['event'] as String,
      data: json['data'],
      channelId: json['channelId'] as String?,
      msgId: json['msgId'] as String,
    );
  }
}
