import 'package:client_example/eds_service.dart';
import 'package:client_example/eds_client.dart';

void main() async {
  // 1. Initialize the service (Singleton/DI pattern ready)
  final edsService = EDSService(baseUrl: 'ws://localhost:8000/ws/eds/');

  // 2. Listen to connection state
  edsService.connectionState.listen((state) {
    print('Connection state: $state');
  });

  // 3. Register for events
  edsService.register('chat:message_received', (data) {
    print('New message: ${data['text']} from ${data['sender']}');
  });

  edsService.register('sys:ping_ack', (data) {
    print('Server Pong: ${data['timestamp']}');
  });

  edsService.register('error', (data) {
    print('Server Error: ${data['message']}');
  });

  // 4. Connect
  print('Connecting to EDS Server...');
  await edsService.connect();

  // 5. Join a channel
  print('Joining chat_101...');
  edsService.joinChannel('chat_101');

  // 6. Emit a custom event (ping)
  print('Sending ping...');
  edsService.emit('chat:ping', params: {'timestamp': DateTime.now().toIso8601String()});

  // Keep the app running for demonstration
  await Future.delayed(const Duration(minutes: 1));
}
