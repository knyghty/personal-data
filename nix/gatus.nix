let
  certificate = "[CERTIFICATE_EXPIRATION] > 336h";
  issue = description: {
    type = "github";
    inherit description;
  };
  health = name: host: {
    inherit name;
    group = "personal-data";
    url = "https://${host}/health";
    interval = "1m";
    conditions = [
      "[STATUS] == 200"
      certificate
    ];
    alerts = [ (issue "The ${name} is down or its certificate expires within 14 days") ];
  };
in
[
  (health "query server" "data.carrick.eu")
  (health "collector" "collector.carrick.eu")
]
