const form = document.querySelector('#deploy');
const key = document.querySelector('#token');
const quoteText = document.querySelector('#quote');
const result = document.querySelector('#result');
const submit = document.querySelector('#submit');
let quote;
let requestId;

try {
  const response = await fetch('/api/quote');
  const data = await response.json();
  if (!response.ok) throw new Error(data.message);
  const price = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(data.monthlyCost);
  quoteText.textContent = `${data.vcpus} vCPU · ${data.memoryMiB / 1024} GB RAM · ${price}/month base price`;
  quote = data;
  submit.disabled = false;
} catch (error) {
  quoteText.textContent = error.message || 'Pricing is unavailable.';
}

form.addEventListener('submit', async event => {
  event.preventDefault();
  if (submit.disabled || !quote || !form.reportValidity()) return;
  submit.disabled = true;
  requestId ??= crypto.randomUUID();
  const label = `latencyscalp-${requestId.slice(0, 12)}`;
  const token = key.value.trim();
  key.value = '';
  result.textContent = `Submitting ${label} to Vultr…`;
  try {
    const response = await fetch('/api/deploy', {
      method: 'POST', redirect: 'error',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
      body: JSON.stringify({ requestId, monthlyCost: quote.monthlyCost, confirmed: true }),
    });
    const data = await response.json();
    if (response.ok) {
      result.textContent = `Vultr accepted ${data.label} (instance ${data.id}).`;
      document.querySelector('#next').hidden = false;
    } else {
      result.textContent = data.message;
      if (!data.uncertain && response.status !== 409) submit.disabled = false;
    }
  } catch {
    result.textContent = `The response was interrupted. Check your Vultr console for ${label} before trying again.`;
  }
});
