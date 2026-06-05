// Attach a submit handler to the form
$( "#flight_delay_classification" ).submit(function( event ) {

  // Stop form from submitting normally
  event.preventDefault();

  // Get some values from elements on the page:
  var $form = $( this ),
    term = $form.find( "input[name='s']" ).val(),
    url = $form.attr( "action" );

  // Send the data using post
  var posting = $.post(
    url,
    $( "#flight_delay_classification" ).serialize()
  );

  // Submit the form and parse the response
  posting.done(function( data ) {
    var response = (typeof data === "string") ? JSON.parse(data) : data;

    if(response.status == "OK") {
      $( "#result" ).empty().append( "Processing..." );

      var proto = (window.location.protocol === "https:") ? "wss://" : "ws://";
      var wsUrl = proto + window.location.host + "/ws/predict/" + response.id;
      var socket = new WebSocket(wsUrl);

      socket.onmessage = function(ev) {
        var prediction = JSON.parse(ev.data);
        renderPage(prediction);
        socket.close();
      };
      socket.onerror = function() {
        $( "#result" ).empty().append( "WebSocket error; recarga la página e inténtalo de nuevo." );
      };
      socket.onclose = function(ev) {
        if (ev.code !== 1000 && ev.code !== 1005) {
          console.log("WebSocket closed", ev.code, ev.reason);
        }
      };
    }
  });
});

// Render the response on the page for splits:
// [-float("inf"), -15.0, 0, 30.0, float("inf")]
function renderPage(response) {

  console.log(response);

  var displayMessage;

if(response.Prediction == 0 || response.Prediction == '0') {
    displayMessage = "Early (15+ Minutes Early)";
  }
  else if(response.Prediction == 1 || response.Prediction == '1') {
    displayMessage = "Slightly Early (0-15 Minute Early)";
  }
  else if(response.Prediction == 2 || response.Prediction == '2') {
    displayMessage = "Slightly Late (0-30 Minute Delay)";
  }
  else if(response.Prediction == 3 || response.Prediction == '3') {
    displayMessage = "Very Late (30+ Minutes Late)";
  }
  
  console.log(displayMessage)

  $( "#result" ).empty().append( displayMessage );
}
