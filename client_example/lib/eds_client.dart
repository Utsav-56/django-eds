import 'dart:async';
import 'dart:convert';
import 'package:web_socket_channel/web_socket_channel.dart';
import 'exceptions.dart';

enum EDSConnectionState { connecting, connected, disconnected, reconnecting }

class EDSClient {
  final String baseUrl;
  final Duration reconnectInterval;

  WebSocketChannel? _channel;
  final _messageController = StreamController<String>.broadcast();
  final _stateController = StreamController<EDSConnectionState>.broadcast();

  EDSConnectionState _state = EDSConnectionState.disconnected;
  bool _shouldReconnect = true;

  EDSClient({required this.baseUrl, this.reconnectInterval = const Duration(seconds: 5)});

  Stream<String> get messages => _messageController.stream;
  Stream<EDSConnectionState> get state => _stateController.stream;
  EDSConnectionState get currentState => _state;

  Future<void> connect() async {
    if (_state == EDSConnectionState.connected) return;

    _shouldReconnect = true;
    await _establishConnection();
  }

  Future<void> _establishConnection() async {
    _updateState(EDSConnectionState.connecting);

    try {
      final uri = Uri.parse(baseUrl);
      _channel = WebSocketChannel.connect(uri);

      _updateState(EDSConnectionState.connected);

      _channel!.stream.listen(
        (message) {
          _messageController.add(message.toString());
        },
        onDone: () {
          _handleDisconnection();
        },
        onError: (error) {
          _handleDisconnection();
        },
      );
    } catch (e) {
      _handleDisconnection();
    }
  }

  void _handleDisconnection() {
    _updateState(EDSConnectionState.disconnected);
    if (_shouldReconnect) {
      _reconnect();
    }
  }

  void _reconnect() {
    _updateState(EDSConnectionState.reconnecting);
    Timer(reconnectInterval, () {
      if (_shouldReconnect) {
        _establishConnection();
      }
    });
  }

  void disconnect() {
    _shouldReconnect = false;
    _channel?.sink.close();
    _updateState(EDSConnectionState.disconnected);
  }

  void sendRaw(String json) {
    if (_state != EDSConnectionState.connected) {
      throw EDSConnectionException('Cannot send message while disconnected');
    }
    _channel?.sink.add(json);
  }

  void _updateState(EDSConnectionState state) {
    _state = state;
    _stateController.add(state);
  }

  void dispose() {
    disconnect();
    _messageController.close();
    _stateController.close();
  }
}
