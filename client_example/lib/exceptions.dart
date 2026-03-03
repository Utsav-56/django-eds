class EDSException implements Exception {
  final String message;
  final dynamic details;

  EDSException(this.message, {this.details});

  @override
  String toString() => 'EDSException: $message ${details ?? ""}';
}

class EDSConnectionException extends EDSException {
  EDSConnectionException(String message, {dynamic details})
      : super(message, details: details);
}

class EDSProtocolException extends EDSException {
  EDSProtocolException(String message, {dynamic details})
      : super(message, details: details);
}
