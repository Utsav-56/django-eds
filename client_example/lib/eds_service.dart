import 'dart:async';
import 'dart:convert';
import 'eds_client.dart';
import 'models.dart';
import 'exceptions.dart';

class EDSService {
  late final EDSClient _client;
  final Map<String, Function(dynamic)> _eventHandlers = {};

  EDSService({required String baseUrl}) {
    _client = EDSClient(baseUrl: baseUrl);
    _client.messages.listen(_handleIncomingMessage);
  }

  Stream<EDSConnectionState> get connectionState => _client.state;

  Future<void> connect() => _client.connect();
  void disconnect() => _client.disconnect();

  /// Register a callback for a specific event from the server
  void register(String eventName, Function(dynamic data) callback) {
    _eventHandlers[eventName] = callback;
  }

  /// Emit an event to the server
  void emit(
    String event, {
    Map<String, dynamic>? params,
    String? channel,
    bool broadcast = false,
  }) {
    final edsEvent = EDSEvent(
      event: event,
      params: params ?? {},
      channel: channel,
      broadcast: broadcast,
    );

    try {
      final jsonStr = json.encode(edsEvent.toJson());
      _client.sendRaw(jsonStr);
    } catch (e) {
      throw EDSProtocolException('Failed to encode event: $e');
    }
  }

  /// High-level helper to join a channel
  void joinChannel(String channelId) {
    emit('sys:join', params: {'channel': channelId});
  }

  /// High-level helper to leave a channel
  void leaveChannel(String channelId) {
    emit('sys:leave', params: {'channel': channelId});
  }

  void _handleIncomingMessage(String rawMessage) {
    try {
      final Map<String, dynamic> json = jsonDecode(rawMessage);
      final message = EDSServerMessage.fromJson(json);

      final handler = _eventHandlers[message.event];
      if (handler != null) {
        handler(message.data);
      } else {
        // Optional: Global unknown event handler
      }
    } catch (e) {
      // Ignored for safety as per requirements, but could be logged
    }
  }

  void dispose() {
    _client.dispose();
  }
}
